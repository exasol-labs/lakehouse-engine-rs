use super::test_support::{lakekeeper, opa, principal, user_error};
use super::*;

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
