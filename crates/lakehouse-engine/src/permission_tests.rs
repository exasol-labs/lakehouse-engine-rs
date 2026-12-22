use super::test_support::{lakekeeper, opa, parsed, user_error};
use super::*;

fn principal(template: &str, user: &str) -> Result<String, String> {
    UserMapping::compile(template).unwrap().principal_for(user)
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
            let message = user_error(parsed(fields).mapped_user("query", || Some(user.into())));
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
    let mode = |fields| {
        let mapped = parsed(fields).mapped_user("query", || Some("ALICE".into()));
        mapped.unwrap().expect("the check is on").policy.mode()
    };

    assert_eq!(mode(lakekeeper), LAKEKEEPER);
    assert_eq!(mode(opa), OPA_TRINO);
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

#[test]
fn an_absent_current_user_is_refused() {
    for fields in [lakekeeper("{{ user }}"), opa("{{ user }}")] {
        let settings = parsed(fields);

        assert!(settings.mapped_user("query", || None).is_err());
        assert!(
            settings
                .mapped_user("query", || Some(String::new()))
                .is_err()
        );
    }
}
