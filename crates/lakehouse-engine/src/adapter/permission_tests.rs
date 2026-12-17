use super::*;

fn user_error<T>(result: Result<T, UdfError>) -> String {
    match result {
        Err(UdfError::User(message)) => message,
        Err(other) => panic!("expected a user error, got {other:?}"),
        Ok(_) => panic!("expected an error"),
    }
}

fn principal(template: &str, user: &str) -> Result<String, UdfError> {
    UserMapping::compile(template)?.principal_for(user)
}

fn checked(mapping: &str) -> PermissionSettings {
    PermissionSettings::parse(Some("LAKEKEEPER"), Some(mapping)).expect("valid properties")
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
        let message = user_error(principal(template, user));
        assert!(message.contains("'user_mapping'"), "{message}");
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
    let settings = PermissionSettings::parse(None, Some("{{ user ")).unwrap();

    let check = settings.check_for(|| panic!("an off check never reads the user"));

    assert!(matches!(check, Ok(PermissionCheck::Off)));
}

#[test]
fn invalid_permission_properties_are_rejected() {
    for (permission_check, user_mapping) in [
        ("OPA", None),
        ("LAKEKEEPER", None),
        ("LAKEKEEPER", Some("{{ user ")),
    ] {
        assert!(PermissionSettings::parse(Some(permission_check), user_mapping).is_err());
    }
}

/// Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog
#[test]
fn the_check_needs_the_iceberg_rest_or_the_lakekeeper_kind() {
    let settings = checked("{{ user }}");

    for kind in [CatalogKind::IcebergRest, CatalogKind::Lakekeeper] {
        assert!(settings.require_supported_kind(kind).is_ok(), "{kind:?}");
    }
    for kind in [
        CatalogKind::UnityCatalogNative,
        CatalogKind::Glue,
        CatalogKind::DirectStorage,
    ] {
        assert_eq!(
            user_error(settings.require_supported_kind(kind)),
            "permission_check = 'LAKEKEEPER' requires the Iceberg REST or the LAKEKEEPER catalog kind"
        );
    }
}

#[test]
fn the_check_needs_a_catalog_uri_ending_in_catalog() {
    let settings = checked("{{ user }}");

    assert!(settings.require_management_url("http://lk/catalog").is_ok());
    assert!(settings.require_management_url("http://lk/api").is_err());
}

#[test]
fn an_absent_current_user_is_refused() {
    let settings = checked("{{ user }}");

    assert!(settings.check_for(|| None).is_err());
    assert!(settings.check_for(|| Some(String::new())).is_err());
}

/// Scenario: A denied table refuses the whole query
#[test]
fn a_denial_names_the_user_the_principal_and_each_denied_table_once() {
    let Ok(PermissionCheck::Enforced(gate)) =
        checked("oidc~{{ user }}").check_for(|| Some("ALICE".into()))
    else {
        panic!("the check must be enforced");
    };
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

    let message = user_error(gate.verdict(&["a.t", "b.u", "b.u", "c.v"], &decisions));

    assert!(
        message.contains("'ALICE'") && message.contains("'oidc~ALICE'"),
        "{message}"
    );
    assert!(message.contains("b.u, c.v"), "{message}");
}
