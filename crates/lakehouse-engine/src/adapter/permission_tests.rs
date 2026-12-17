use super::*;
use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::pushdown::test_support::nullable_field;

fn user_error<T>(result: Result<T, UdfError>) -> String {
    match result {
        Err(UdfError::User(message)) => message,
        Err(other) => panic!("expected a user error, got {other:?}"),
        Ok(_) => panic!("expected an error"),
    }
}

fn principal(template: &str, user: &str) -> Result<String, String> {
    UserMapping::compile(template).unwrap().principal_for(user)
}

const OPA_URI: &str = "http://opa:8181/v1/data/trino/allow";

fn lakekeeper(mapping: &str) -> PolicyFields<'_> {
    PolicyFields {
        permission_check: Some("LAKEKEEPER"),
        user_mapping: Some(mapping),
        ..PolicyFields::default()
    }
}

fn opa(mapping: &str) -> PolicyFields<'_> {
    PolicyFields {
        permission_check: Some("OPA_TRINO"),
        opa_policy_uri: Some(OPA_URI),
        ..lakekeeper(mapping)
    }
}

fn parsed(fields: PolicyFields<'_>) -> PermissionSettings {
    PermissionSettings::parse(fields).expect("valid fields")
}

fn bearer() -> ConnectionCreds {
    ConnectionCreds {
        token: Some("tok".into()),
        ..ConnectionCreds::default()
    }
}

fn gate(fields: PolicyFields<'_>) -> PermissionGate {
    let Ok(PermissionCheck::Enforced(gate)) = parsed(fields).check_for(|| Some("ALICE".into()))
    else {
        panic!("the check must be enforced");
    };
    gate
}

#[test]
fn a_template_maps_the_user_to_a_principal() {
    assert_eq!(
        principal("oidc~{{ user | lower }}@corp.net", "ALICE").unwrap(),
        "oidc~alice@corp.net"
    );
    assert_eq!(
        principal("{{ {'ALICE': 'oidc~a'}[user] }}", "ALICE").unwrap(),
        "oidc~a"
    );
}

#[test]
fn a_user_without_a_valid_principal_is_refused() {
    let lookup = "{{ {'ALICE': 'oidc~a'}[user] }}";
    for (template, user) in [
        (lookup, "BOB"),
        ("{{ '' }}", "ALICE"),
        ("a b{{ user }}", "ALICE"),
    ] {
        assert!(principal(template, user).is_err(), "{template}");
        for (fields, identity) in [
            (lakekeeper(template), "a Lakekeeper principal"),
            (opa(template), "a Trino user"),
        ] {
            let message = user_error(parsed(fields).check_for(|| Some(user.into())));
            for part in [user, "'user_mapping' cannot map it", identity] {
                assert!(message.contains(part), "needs {part}: {message}");
            }
        }
    }
}

#[test]
fn a_user_name_is_data_and_never_template_text() {
    assert_eq!(
        principal("oidc~{{ user }}", "{{7*7}}").unwrap(),
        "oidc~{{7*7}}"
    );
}

#[test]
fn a_template_that_does_not_compile_is_rejected() {
    assert!(user_error(UserMapping::compile("{{ user ").map(drop)).contains("does not compile"));
}

/// Scenario: A CONNECTION without permission_check leaves every request unchanged and contacts no management API
#[test]
fn an_absent_permission_check_is_off_and_compiles_nothing() {
    let settings = parsed(PolicyFields {
        permission_check: None,
        opa_policy_uri: Some("not a url"),
        ..lakekeeper("{{ user ")
    });

    let check = settings.check_for(|| panic!("an off check never reads the user"));

    assert!(matches!(check, Ok(PermissionCheck::Off)));
}

#[test]
fn the_mode_matches_in_any_letter_case_and_lakekeeper_ignores_the_opa_fields() {
    let lakekeeper = PolicyFields {
        permission_check: Some("lakeKeeper"),
        opa_policy_uri: Some("not a url"),
        ..lakekeeper("{{ user }}")
    };
    let opa = PolicyFields {
        permission_check: Some("opa_Trino"),
        ..opa("{{ user }}")
    };

    assert_eq!(gate(lakekeeper).policy.mode(), LAKEKEEPER);
    assert_eq!(gate(opa).policy.mode(), OPA_TRINO);
}

#[test]
fn invalid_permission_fields_are_rejected_naming_the_field() {
    let unrecognized = PolicyFields {
        permission_check: Some("OPA"),
        ..lakekeeper("{{ user }}")
    };
    let without_mapping = |fields| PolicyFields {
        user_mapping: None,
        ..fields
    };
    let at = |opa_policy_uri| PolicyFields {
        opa_policy_uri,
        ..opa("{{ user }}")
    };
    for (fields, parts) in [
        (
            unrecognized,
            &["'OPA'", "'LAKEKEEPER'", "'OPA_TRINO'", "absent"][..],
        ),
        (without_mapping(lakekeeper("")), &["'user_mapping'"]),
        (without_mapping(opa("")), &["'user_mapping'", "Trino user"]),
        (lakekeeper("{{ user "), &["'user_mapping'", "line 1"]),
        (opa("{{ user "), &["'user_mapping'", "line 1"]),
        (at(None), &["'opa_policy_uri'"]),
        (at(Some("opa:8181/allow")), &["'opa_policy_uri'"]),
    ] {
        let message = user_error(PermissionSettings::parse(fields));
        for part in parts {
            assert!(message.contains(part), "needs {part}: {message}");
        }
    }
}

/// Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog
#[test]
fn each_mode_needs_a_catalog_kind_it_supports() {
    use CatalogKind::{DirectStorage, Glue, IcebergRest, Lakekeeper, UnityCatalogNative};
    for (fields, supported, refusal) in [
        (
            lakekeeper("{{ user }}"),
            &[IcebergRest, Lakekeeper][..],
            "permission_check = 'LAKEKEEPER' requires the Iceberg REST or the LAKEKEEPER catalog kind",
        ),
        (
            opa("{{ user }}"),
            &[IcebergRest],
            "permission_check = 'OPA_TRINO' requires the Iceberg REST catalog kind",
        ),
    ] {
        let settings = parsed(fields);
        for kind in [
            IcebergRest,
            Lakekeeper,
            UnityCatalogNative,
            Glue,
            DirectStorage,
        ] {
            let checked = settings.require_connection(kind, "http://lk/catalog", &bearer());
            if supported.contains(&kind) {
                assert!(checked.is_ok(), "{kind:?}");
            } else {
                assert_eq!(user_error(checked), refusal, "{kind:?}");
            }
        }
    }
}

#[test]
fn lakekeeper_needs_a_catalog_uri_and_opa_needs_a_bearer() {
    let needs = |fields, uri, creds: &ConnectionCreds| {
        parsed(fields).require_connection(CatalogKind::IcebergRest, uri, creds)
    };
    let none = ConnectionCreds::default();

    needs(lakekeeper("{{ user }}"), "http://lk/catalog", &none).unwrap();
    needs(opa("{{ user }}"), "http://rest/api", &bearer()).unwrap();
    assert!(needs(lakekeeper("{{ user }}"), "http://lk/api", &bearer()).is_err());
    let message = user_error(needs(opa("{{ user }}"), "http://lk/catalog", &none));
    assert!(
        message.contains("'token'") && message.contains("'client_id'"),
        "{message}"
    );
}

#[test]
fn an_absent_current_user_is_refused() {
    for fields in [lakekeeper("{{ user }}"), opa("{{ user }}")] {
        let settings = parsed(fields);

        assert!(settings.check_for(|| None).is_err());
        assert!(settings.check_for(|| Some(String::new())).is_err());
    }
}

/// Scenario: A denied table refuses the whole query
#[test]
fn a_denial_names_the_user_the_principal_and_each_denied_table_once() {
    let decisions = [
        TableReadDecision {
            table: "a.t".into(),
            allowed: true,
        },
        TableReadDecision {
            table: "b.u".into(),
            allowed: false,
        },
    ];

    for (fields, identity) in [
        (
            lakekeeper("lk~{{ user }}"),
            "the Lakekeeper principal 'lk~ALICE'",
        ),
        (opa("lk~{{ user }}"), "the Trino user 'lk~ALICE'"),
    ] {
        let verdict = gate(fields).verdict(&["a.t", "b.u", "b.u", "c.v"], &decisions, "Why.");
        let message = user_error(verdict);

        for part in ["'ALICE'", identity, "may not read b.u, c.v. Why."] {
            assert!(message.contains(part), "needs {part}: {message}");
        }
    }
}

#[test]
fn opa_is_asked_about_every_column_by_its_source_name() {
    let note = |name: &str, refused: Option<&str>| {
        ColumnDeclaration {
            source_type: nullable_field(name, "utf8"),
            partition: None,
            refused: refused.map(str::to_string),
        }
        .encode()
    };
    let (street, shape) = (note("Straße", None), note("Shape", Some("not read")));
    let notes = TableNotes {
        table: "SALES",
        columns: vec![("SHAPE", Some(&shape)), ("STRASSE", Some(&street))],
    };

    assert_eq!(source_columns(&notes).unwrap(), ["Straße", "Shape"]);
}
