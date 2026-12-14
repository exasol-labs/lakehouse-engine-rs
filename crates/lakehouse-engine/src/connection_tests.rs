use super::*;

#[test]
fn token_parsed_from_json() {
    let json = serde_json::json!({
        "warehouse": "wh",
        "token": "my-secret-token"
    });
    let creds = parse_creds(&json);

    assert_eq!(creds.token.as_deref(), Some("my-secret-token"));
    assert_eq!(creds.client_id, None);
    assert_eq!(creds.client_secret, None);
    assert_eq!(creds.oauth2_server_uri, None);
    assert_eq!(creds.scope, None);
}

#[test]
fn oauth_client_creds_parsed_from_json() {
    let json = serde_json::json!({
        "warehouse": "wh",
        "client_id": "my-client-id",
        "client_secret": "my-client-secret",
        "oauth2_server_uri": "https://auth.example.com/token",
        "scope": "catalog:read"
    });
    let creds = parse_creds(&json);

    assert_eq!(creds.client_id.as_deref(), Some("my-client-id"));
    assert_eq!(creds.client_secret.as_deref(), Some("my-client-secret"));
    assert_eq!(
        creds.oauth2_server_uri.as_deref(),
        Some("https://auth.example.com/token")
    );
    assert_eq!(creds.scope.as_deref(), Some("catalog:read"));
    assert_eq!(creds.token, None);
}

#[test]
fn oauth_optional_fields_absent_when_not_supplied() {
    let json = serde_json::json!({
        "warehouse": "wh",
        "client_id": "my-client-id",
        "client_secret": "my-client-secret"
    });
    let creds = parse_creds(&json);

    assert_eq!(creds.oauth2_server_uri, None);
    assert_eq!(creds.scope, None);
}

#[test]
fn new_auth_fields_default_to_none() {
    let json = serde_json::json!({
        "warehouse": "wh",
        "endpoint": "http://s3.example.com",
        "region": "us-east-1",
        "access_key": "AKID",
        "secret_key": "SECRET"
    });
    let creds = parse_creds(&json);

    assert_eq!(creds.token, None);
    assert_eq!(creds.client_id, None);
    assert_eq!(creds.client_secret, None);
    assert_eq!(creds.oauth2_server_uri, None);
    assert_eq!(creds.scope, None);
}

fn user_error<T: std::fmt::Debug>(result: Result<T, UdfError>) -> String {
    match result {
        Err(UdfError::User(message)) => message,
        other => panic!("expected a user error, got {other:?}"),
    }
}

#[test]
fn an_unknown_field_is_refused_naming_the_nearest_known_name_and_no_value() {
    let json = serde_json::json!({
        "warehouse": "wh",
        "permision_check": "SECRET_ONE",
        "Warehouse": "SECRET_TWO",
        "made_up_field": "SECRET_THREE",
    });

    let message = user_error(check_field_names("C", &json));

    for entry in [
        "CONNECTION 'C'",
        "unknown field 'permision_check' (did you mean 'permission_check'?)",
        "unknown field 'Warehouse' (did you mean 'warehouse'?)",
        "unknown field 'made_up_field'",
    ] {
        assert!(message.contains(entry), "{entry}: {message}");
    }
    assert!(
        !message.contains("'made_up_field' (did you mean"),
        "{message}"
    );
    assert!(!message.contains("SECRET_"), "{message}");
}

/// Scenario: Every field a CONNECTION reader reads is known under every catalog kind
#[test]
fn every_field_a_reader_reads_is_known() {
    let names = [
        "warehouse",
        "endpoint",
        "region",
        "access_key",
        "secret_key",
        "session_token",
        "path_style",
        "use_sigv4",
        "use_vended_credentials",
        "token",
        "client_id",
        "client_secret",
        "oauth2_server_uri",
        "scope",
        "account_name",
        "account_key",
        "sas_token",
        "aws_assume_role_arn",
        "aws_external_id",
        "aws_sts_endpoint",
        "permission_check",
        "user_mapping",
    ];
    let json = serde_json::Value::Object(
        names
            .iter()
            .map(|name| (name.to_string(), serde_json::json!("x")))
            .collect(),
    );

    check_field_names("C", &json).expect("every known field name passes");
    assert_eq!(FIELD_NAMES.len(), names.len());
}

#[test]
fn policy_fields_read_a_string_and_an_empty_string_as_absent() {
    let json = serde_json::json!({"permission_check": "LAKEKEEPER", "user_mapping": ""});

    let policy = policy_fields("C", &json).expect("string values");

    assert_eq!(policy.permission_check.as_deref(), Some("LAKEKEEPER"));
    assert_eq!(policy.user_mapping, None);
}

#[test]
fn a_policy_field_that_is_not_a_string_is_refused() {
    for (field, value) in [
        ("permission_check", serde_json::json!(true)),
        ("user_mapping", serde_json::json!({"ALICE": "a"})),
        ("user_mapping", serde_json::Value::Null),
    ] {
        let json = serde_json::json!({ field: value });

        let message = user_error(policy_fields("C", &json));

        assert!(
            message.contains("CONNECTION 'C'")
                && message.contains(&format!("'{field}'"))
                && message.contains("must be a JSON string"),
            "{message}"
        );
    }
}
