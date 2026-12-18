use super::*;
use crate::adapter::pushdown::test_support::{ast, col, compare, is_not_null, str_lit};
use crate::adapter::virtual_table::test_support::virtual_table;
use crate::types::exasol_type::ExasolType;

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
        opa_row_filters_uri: Some("not a url"),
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
        opa_row_filters_uri: Some("not a url"),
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
    let row_filters_at = |opa_row_filters_uri| PolicyFields {
        opa_row_filters_uri,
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
        (row_filters_at(Some("ftp://x")), &["'opa_row_filters_uri'"]),
        (
            row_filters_at(Some("http://svc@opa/rowFilters")),
            &["'opa_row_filters_uri'"],
        ),
    ] {
        let message = user_error(PermissionSettings::parse(fields));
        for part in parts {
            assert!(message.contains(part), "needs {part}: {message}");
        }
    }
}

/// Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog
#[test]
fn each_mode_needs_the_iceberg_rest_or_the_lakekeeper_kind() {
    for (fields, mode) in [
        (lakekeeper("{{ user }}"), "LAKEKEEPER"),
        (opa("{{ user }}"), "OPA_TRINO"),
    ] {
        let settings = parsed(fields);
        let under = |kind| settings.require_connection(kind, "http://lk/catalog", &bearer());

        for kind in [CatalogKind::IcebergRest, CatalogKind::Lakekeeper] {
            assert!(under(kind).is_ok(), "{mode} {kind:?}");
        }
        for kind in [
            CatalogKind::UnityCatalogNative,
            CatalogKind::Glue,
            CatalogKind::DirectStorage,
        ] {
            assert_eq!(
                user_error(under(kind)),
                format!(
                    "permission_check = '{mode}' requires the Iceberg REST or the LAKEKEEPER \
                     catalog kind"
                )
            );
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

/// The virtual tables `a.t`, `b.u`, and `c.v`.
fn tables() -> [VirtualTable; 3] {
    ["a.t", "b.u", "c.v"].map(|source| {
        virtual_table(&source.replace('.', "_").to_uppercase())
            .identifier(source)
            .build()
    })
}

fn decisions(allowed: &[(&str, bool)]) -> Vec<TableReadDecision> {
    allowed
        .iter()
        .map(|(table, allowed)| TableReadDecision {
            table: table.to_string(),
            allowed: *allowed,
        })
        .collect()
}

/// Scenario: A denied table refuses the whole query
#[test]
fn a_denial_names_the_user_the_principal_and_each_denied_table_once() {
    let [t, u, v] = tables();
    let read = |table, columns: &[&'static str]| TableRead {
        table,
        columns: columns.to_vec(),
    };
    let asked = [
        read(&t, &["Id"]),
        read(&u, &["Id", "Secret"]),
        read(&u, &["Id", "Secret"]),
        read(&v, &[]),
    ];
    let decided = decisions(&[("a.t", true), ("b.u", false)]);

    for (fields, identity, denied) in [
        (
            lakekeeper("lk~{{ user }}"),
            "the Lakekeeper principal 'lk~ALICE'",
            "may not read b.u, c.v. Why.",
        ),
        (
            opa("lk~{{ user }}"),
            "the Trino user 'lk~ALICE'",
            "may not read b.u (columns id, secret), c.v (no column). Why.",
        ),
    ] {
        let message = user_error(gate(fields).admissions(&asked, &decided, "Why."));

        for part in ["'ALICE'", identity, denied] {
            assert!(message.contains(part), "needs {part}: {message}");
        }
    }
}

#[test]
fn an_allowed_check_admits_what_its_policy_decided() {
    let [t, u, _] = tables();
    let asked = [
        TableRead {
            table: &t,
            columns: vec!["Id", "Secret"],
        },
        TableRead {
            table: &u,
            columns: vec![],
        },
    ];
    let decided = decisions(&[("a.t", true), ("b.u", true)]);
    let admitted = |fields| gate(fields).admissions(&asked, &decided, "Why.").unwrap();

    assert_eq!(
        admitted(lakekeeper("{{ user }}")),
        [
            ("a.t".to_string(), Admission::WholeTable),
            ("b.u".to_string(), Admission::WholeTable),
        ]
    );
    assert_eq!(
        admitted(opa("{{ user }}")),
        [
            (
                "a.t".to_string(),
                Admission::Columns(vec!["Id".to_string(), "Secret".to_string()])
            ),
            ("b.u".to_string(), Admission::Columns(vec![])),
        ],
        "OPA admits the columns it was asked about, spelled as the source spells them"
    );
}

const ROW_FILTERS_URI: &str = "http://opa:8181/v1/data/trino/rowFilters";

fn filtered(mapping: &str) -> PolicyFields<'_> {
    PolicyFields {
        opa_row_filters_uri: Some(ROW_FILTERS_URI),
        ..opa(mapping)
    }
}

fn orders() -> VirtualTable {
    virtual_table("ORDERS")
        .identifier("sales.orders")
        .columns(&[
            ("ID", ExasolType::decimal(18, 0)),
            (
                "REGION",
                ExasolType::Varchar {
                    size: 10,
                    ascii: false,
                },
            ),
        ])
        .build()
}

fn row_filter(expression: &str, identity: Option<&str>) -> OpaRowFilter {
    OpaRowFilter {
        expression: expression.to_string(),
        identity: identity.map(str::to_string),
    }
}

#[test]
fn only_an_opa_check_with_a_row_filter_address_filters_rows() {
    assert!(gate(filtered("{{ user }}")).filters_rows());
    assert!(!gate(opa("{{ user }}")).filters_rows());
    assert!(!gate(lakekeeper("{{ user }}")).filters_rows());
}

#[test]
fn the_row_filters_of_a_table_combine_with_and_as_the_querying_user() {
    let gate = gate(filtered("t~{{ user }}"));
    let region = ast(&compare("predicate_equal", col("REGION"), str_lit("EU")));
    let id = ast(&is_not_null(col("ID")));

    for (filters, expected) in [
        (vec![], None),
        (
            vec![row_filter("region = 'EU'", None)],
            Some(region.clone()),
        ),
        (
            vec![row_filter("region = 'EU'", Some("t~ALICE"))],
            Some(region.clone()),
        ),
        (
            vec![
                row_filter("region = 'EU'", None),
                row_filter("id IS NOT NULL", None),
            ],
            Some(vs_expression::Expr::And(vec![region, id])),
        ),
    ] {
        assert_eq!(
            gate.row_filter_of(&orders(), filters.clone()).unwrap(),
            expected,
            "{filters:?}"
        );
    }
}

#[test]
fn a_row_filter_for_another_identity_is_refused() {
    let message = user_error(
        gate(filtered("t~{{ user }}"))
            .row_filter_of(&orders(), vec![row_filter("region = 'EU'", Some("t~BOB"))]),
    );

    for part in ["sales.orders", "only as the querying user"] {
        assert!(message.contains(part), "needs {part}: {message}");
    }
}

#[test]
fn a_row_filter_refusal_names_the_user_the_table_and_the_fault_only() {
    for (filter, fault) in [
        ("lower(region) = 'eu'", "a function call"),
        ("nope = 1", "'nope'"),
        ("id = 'x'", "not all numeric, all string, or all boolean"),
    ] {
        let message = user_error(
            gate(filtered("t~{{ user }}")).row_filter_of(&orders(), vec![row_filter(filter, None)]),
        );

        for part in ["'ALICE'", "sales.orders", "opa_row_filters_uri", fault] {
            assert!(message.contains(part), "{filter} needs {part}: {message}");
        }
        assert!(!message.contains(filter), "{filter}: {message}");
    }
}
