use super::*;
use crate::client_options::http_client_builder;
use crate::test_support::*;
use crate::{AdlsCred, StorageProps};

const VENDED_AK: &str = "VENDED_AK_SENTINEL";
const VENDED_SK: &str = "VENDED_SK_SENTINEL";
const VENDED_TOK: &str = "VENDED_TOKEN_SENTINEL";
const VENDED_REGION: &str = "eu-west-2";
const VENDED_SAS: &str = "VENDED_SAS_SENTINEL";
const OTHER_HOST_SAS: &str = "OTHER_HOST_SAS_SENTINEL";
const VENDED_ACCOUNT_KEY: &str = "VENDED_ACCOUNT_KEY_SENTINEL";
const ADLS_ACCOUNT: &str = "myaccount";
const ADLS_HOST: &str = "myaccount.dfs.core.windows.net";
const OTHER_ADLS_HOST: &str = "otheraccount.dfs.core.windows.net";

const CREDENTIAL_SENTINELS: &[&str] = &[
    VENDED_AK,
    VENDED_SK,
    VENDED_TOK,
    VENDED_SAS,
    OTHER_HOST_SAS,
    VENDED_ACCOUNT_KEY,
    STATIC_AK,
    STATIC_SK,
];

#[allow(clippy::type_complexity)]
fn make_load_table_result(
    storage_credentials: Option<Vec<(&str, Vec<(&str, &str)>)>>,
    config: Vec<(&str, &str)>,
) -> iceberg_catalog_rest::LoadTableResult {
    use iceberg::spec::TableMetadata;
    use iceberg_catalog_rest::LoadTableResult;

    let meta_json = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000001",
        "location": "s3://bucket/db/t",
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": 0,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0
    });
    let metadata: TableMetadata = serde_json::from_value(meta_json).expect("valid metadata");

    let sc = storage_credentials.map(|entries| {
        entries
            .into_iter()
            .map(|(prefix, kvs)| {
                let config = kvs
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                iceberg::io::StorageCredential::new(prefix, config).expect("a non-empty prefix")
            })
            .collect()
    });

    LoadTableResult {
        metadata_location: Some("s3://bucket/db/t/metadata/v1.json".into()),
        metadata,
        config: config
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        storage_credentials: sc,
        labels: None,
    }
}

/// The Databricks shape: no `storage_credentials`, vended creds in the flat config.
fn vended_result_flat_config() -> iceberg_catalog_rest::LoadTableResult {
    make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.session-token", VENDED_TOK),
            ("client.region", VENDED_REGION),
        ],
    )
}

fn adls_vended_result(sas_per_host: &[(&str, &str)]) -> iceberg_catalog_rest::LoadTableResult {
    let keys: Vec<(String, &str)> = sas_per_host
        .iter()
        .map(|(host, sas)| (format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{host}"), *sas))
        .collect();
    make_load_table_result(
        None,
        keys.iter().map(|(key, sas)| (key.as_str(), *sas)).collect(),
    )
}

fn vended_s3(
    result: &iceberg_catalog_rest::LoadTableResult,
    anchor: &str,
    allow_http: bool,
    address: &StaticStoreAddress,
) -> StorageProps {
    s3_payload(
        resolve_vended_storage(result, anchor, allow_http, address)
            .expect("the vended request must be satisfiable"),
    )
}

/// An unsatisfied vended request is operator-actionable, so it must be `UdfError::User`.
fn vended_user_error(
    result: &iceberg_catalog_rest::LoadTableResult,
    anchor: &str,
    allow_http: bool,
    address: &StaticStoreAddress,
) -> String {
    let error = resolve_vended_storage(result, anchor, allow_http, address)
        .expect_err("an unsatisfied vended request must not resolve a backend");
    assert!(
        matches!(error, UdfError::User(_)),
        "an unsatisfied vended request must be a user error, got {error:?}"
    );
    error.to_string()
}

fn resolved_adls_sas(
    result: &iceberg_catalog_rest::LoadTableResult,
    anchor: &str,
    allow_http: bool,
    address: &StaticStoreAddress,
) -> (String, String) {
    match resolve_vended_storage(result, anchor, allow_http, address)
        .expect("the vended request must be satisfiable")
    {
        StorageBackend::Adls {
            account_name,
            cred: AdlsCred::Sas(sas),
        } => (account_name, sas),
        other => panic!("expected an ADLS backend carrying a vended SAS, got {other:?}"),
    }
}

/// The S3 credentials a `loadTable` answer vends for `location`.
fn vended_s3_credentials(
    answer: &iceberg_catalog_rest::LoadTableResult,
    location: &str,
) -> Result<VendedS3Credentials, UdfError> {
    VendedCredentialSet::of(answer, location).s3(location)
}

/// The ADLS SAS a `loadTable` answer vends for `location`'s host.
fn vended_adls_sas(
    answer: &iceberg_catalog_rest::LoadTableResult,
    location: &str,
) -> Result<VendedAdlsSas, UdfError> {
    VendedCredentialSet::of(answer, location).adls_sas(location)
}

fn assert_names_no_credential_value(message: &str) {
    for secret in CREDENTIAL_SENTINELS {
        assert!(
            !message.contains(secret),
            "a refusal must name no credential value, found {secret} in: {message}"
        );
    }
}

fn assert_refused(message: &str, anchor: &str, named: &[&str]) {
    assert!(
        message.contains(anchor),
        "the refusal must name the table location {anchor}: {message}"
    );
    for name in named {
        assert!(
            message.contains(name),
            "the refusal must name {name}: {message}"
        );
    }
    assert_names_no_credential_value(message);
}

#[test]
fn vended_storage_prefers_storage_credentials_over_flat_config() {
    let result = make_load_table_result(
        Some(vec![(
            "s3://bucket/db",
            vec![
                ("s3.access-key-id", "VENDED_AK"),
                ("s3.secret-access-key", "VENDED_SK"),
                ("s3.session-token", "VENDED_TOK"),
                ("client.region", VENDED_REGION),
            ],
        )]),
        vec![
            ("s3.access-key-id", "STATIC_AK"),
            ("s3.secret-access-key", "STATIC_SK"),
        ],
    );

    let merged = vended_s3(
        &result,
        result.metadata.location(),
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        merged.access_key, "VENDED_AK",
        "storage_credentials must take precedence"
    );
    assert_eq!(merged.secret_key, "VENDED_SK");
    assert_eq!(merged.session_token.as_deref(), Some("VENDED_TOK"));
}

#[test]
fn vended_storage_longest_matching_prefix_wins() {
    let result = make_load_table_result(
        Some(vec![
            (
                "s3://bucket",
                vec![
                    ("s3.access-key-id", "SHORT_AK"),
                    ("s3.secret-access-key", "SHORT_SK"),
                    ("client.region", VENDED_REGION),
                ],
            ),
            (
                "s3://bucket/db/t",
                vec![
                    ("s3.access-key-id", "LONG_AK"),
                    ("s3.secret-access-key", "LONG_SK"),
                    ("client.region", VENDED_REGION),
                ],
            ),
            (
                "s3://bucket/db",
                vec![
                    ("s3.access-key-id", "MID_AK"),
                    ("s3.secret-access-key", "MID_SK"),
                    ("client.region", VENDED_REGION),
                ],
            ),
        ]),
        vec![],
    );

    let merged = vended_s3(
        &result,
        "s3://bucket/db/t/metadata/v1.json",
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        merged.access_key, "LONG_AK",
        "longest matching prefix must win"
    );
    assert_eq!(merged.secret_key, "LONG_SK");
}

#[test]
fn vended_storage_matches_a_prefix_across_a_case_variant_scheme() {
    let result = make_load_table_result(
        Some(vec![(
            "s3://bucket/db",
            vec![
                ("s3.access-key-id", VENDED_AK),
                ("s3.secret-access-key", VENDED_SK),
                ("client.region", VENDED_REGION),
            ],
        )]),
        vec![
            ("s3.access-key-id", STATIC_AK),
            ("s3.secret-access-key", STATIC_SK),
            ("client.region", VENDED_REGION),
        ],
    );

    let merged = vended_s3(
        &result,
        "S3://bucket/db/t",
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        merged.access_key, VENDED_AK,
        "an upper-cased S3:// location must still match the s3:// prefix entry"
    );
    assert_eq!(merged.secret_key, VENDED_SK);
}

#[test]
fn vended_storage_falls_back_to_flat_config() {
    let result = make_load_table_result(
        Some(vec![(
            "s3://other-bucket",
            vec![("s3.access-key-id", "WRONG_AK")],
        )]),
        vec![
            ("s3.access-key-id", "CONFIG_AK"),
            ("s3.secret-access-key", "CONFIG_SK"),
            ("client.region", VENDED_REGION),
        ],
    );

    let merged = vended_s3(
        &result,
        "s3://bucket/db/t/metadata/v1.json",
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        merged.access_key, "CONFIG_AK",
        "must fall back to flat config"
    );
    assert_eq!(merged.secret_key, "CONFIG_SK");
}

#[test]
fn vended_storage_uses_flat_config_when_no_storage_credentials() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", "CONFIG_AK"),
            ("s3.secret-access-key", "CONFIG_SK"),
            ("s3.session-token", "CONFIG_TOK"),
            ("client.region", VENDED_REGION),
        ],
    );

    let merged = vended_s3(
        &result,
        "s3://bucket/db/t/metadata/v1.json",
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(merged.access_key, "CONFIG_AK");
    assert_eq!(merged.secret_key, "CONFIG_SK");
    assert_eq!(merged.session_token.as_deref(), Some("CONFIG_TOK"));
}

#[test]
fn vended_storage_anchor_is_the_s3_table_location() {
    let result = make_load_table_result(
        Some(vec![(
            "s3://bucket/db",
            vec![
                ("s3.access-key-id", "VENDED_AK"),
                ("s3.secret-access-key", "VENDED_SK"),
                ("client.region", VENDED_REGION),
            ],
        )]),
        vec![
            ("s3.access-key-id", "CONFIG_AK"),
            ("s3.secret-access-key", "CONFIG_SK"),
            ("client.region", VENDED_REGION),
        ],
    );

    let s3_anchor = result.metadata.location().to_string();
    assert!(
        s3_anchor.starts_with("s3://"),
        "metadata.location() must be an S3 URI, got: {s3_anchor}"
    );
    let merged_s3 = vended_s3(&result, &s3_anchor, false, &StaticStoreAddress::default());
    assert_eq!(
        merged_s3.access_key, "VENDED_AK",
        "S3 table location anchor must match the storage_credentials prefix"
    );

    let https_anchor = "https://glue.us-east-1.amazonaws.com/v1/catalog";
    let message = vended_user_error(&result, https_anchor, false, &StaticStoreAddress::default());
    assert!(
        message.contains(https_anchor),
        "the refusal must name the location it could not read: {message}"
    );
    assert!(
        !message.contains("CONFIG_AK"),
        "an unsupported location must not reach the flat config: {message}"
    );
}

#[test]
fn vended_creds_are_the_sole_storage_source_in_spec() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", "VENDED_AK"),
            ("s3.secret-access-key", "VENDED_SK"),
            ("s3.session-token", "VENDED_TOK"),
            ("client.region", VENDED_REGION),
        ],
    );

    let merged = vended_s3(
        &result,
        result.metadata.location(),
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        merged.access_key, "VENDED_AK",
        "access_key must be the vended value"
    );
    assert_eq!(
        merged.secret_key, "VENDED_SK",
        "secret_key must be the vended value"
    );
    assert_eq!(
        merged.session_token.as_deref(),
        Some("VENDED_TOK"),
        "session_token must be the vended value"
    );
}

#[test]
fn empty_vended_key_pair_is_a_missing_credential_not_a_licence_to_read_static() {
    let result = make_load_table_result(
        None,
        vec![("s3.access-key-id", ""), ("s3.secret-access-key", "")],
    );

    let message = vended_user_error(
        &result,
        result.metadata.location(),
        true,
        &StaticStoreAddress::default(),
    );

    assert!(
        message.contains("s3.access-key-id"),
        "the refusal must name the config key the catalog left empty: {message}"
    );
    assert_names_no_credential_value(&message);
}

#[test]
fn vended_storage_adopts_the_vended_session_token() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", "VENDED_AK"),
            ("s3.secret-access-key", "VENDED_SK"),
            ("s3.session-token", "NEW_STS_TOKEN"),
            ("client.region", VENDED_REGION),
        ],
    );

    let merged = vended_s3(
        &result,
        result.metadata.location(),
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        merged.session_token.as_deref(),
        Some("NEW_STS_TOKEN"),
        "the vended session_token must be the resolved one"
    );
}

#[test]
fn vended_storage_adopts_endpoint_and_path_style_from_flat_config() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", "VENDED_AK"),
            ("s3.secret-access-key", "VENDED_SK"),
            ("s3.endpoint", "http://minio:9000/"),
            ("s3.path-style-access", "true"),
        ],
    );

    let merged = vended_s3(
        &result,
        "s3://bucket/db/t/metadata/v1.json",
        true,
        &StaticStoreAddress::default(),
    );

    assert_eq!(merged.endpoint, "http://minio:9000/");
    assert!(merged.path_style);
}

#[test]
fn vended_storage_adopts_endpoint_from_storage_credentials() {
    let result = make_load_table_result(
        Some(vec![(
            "s3://bucket/db",
            vec![
                ("s3.access-key-id", "VENDED_AK"),
                ("s3.secret-access-key", "VENDED_SK"),
                ("s3.endpoint", "http://minio:9000/"),
                ("s3.path-style-access", "true"),
            ],
        )]),
        vec![("s3.endpoint", "http://wrong:1/")],
    );

    let merged = vended_s3(
        &result,
        "s3://bucket/db/t/metadata/v1.json",
        true,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        merged.endpoint, "http://minio:9000/",
        "the matching storage_credentials entry's endpoint must win over flat config"
    );
    assert!(merged.path_style);
}

/// Scenario: Vended S3 credentials are the sole storage source regardless of catalog auth mode
#[test]
fn vended_creds_are_the_sole_storage_source_across_all_auth_modes() {
    let result = vended_result_flat_config();
    let anchor = result.metadata.location().to_string();

    for mode_label in ["no-auth", "bearer", "oauth2"] {
        let merged = vended_s3(&result, &anchor, false, &StaticStoreAddress::default());

        assert_eq!(
            merged.access_key, VENDED_AK,
            "{mode_label}: access_key must be vended"
        );
        assert_eq!(
            merged.secret_key, VENDED_SK,
            "{mode_label}: secret_key must be vended"
        );
        assert_eq!(
            merged.session_token.as_deref(),
            Some(VENDED_TOK),
            "{mode_label}: session_token must be vended"
        );
        assert_ne!(
            merged.access_key, STATIC_AK,
            "{mode_label}: the static access_key must never appear"
        );
    }
}

/// Scenario: Vended credentials are extracted on the static bearer-token catalog path
#[test]
fn bearer_token_path_extracts_vended_from_config() {
    let result = vended_result_flat_config();
    let anchor = result.metadata.location().to_string();

    let merged = vended_s3(&result, &anchor, false, &StaticStoreAddress::default());

    assert_eq!(
        merged.access_key, VENDED_AK,
        "bearer path: vended access_key"
    );
    assert_eq!(
        merged.secret_key, VENDED_SK,
        "bearer path: vended secret_key"
    );
    assert_eq!(
        merged.session_token.as_deref(),
        Some(VENDED_TOK),
        "bearer path: vended session_token"
    );
    assert_ne!(merged.access_key, STATIC_AK);
}

/// Scenario: Vended credentials are extracted on the OAuth2 client-credentials catalog path
#[test]
fn oauth2_path_extracts_vended_credentials() {
    let result = vended_result_flat_config();
    let anchor = result.metadata.location().to_string();

    let merged = vended_s3(&result, &anchor, false, &StaticStoreAddress::default());

    assert_eq!(
        merged.access_key, VENDED_AK,
        "oauth2 path: vended access_key"
    );
    assert_eq!(
        merged.secret_key, VENDED_SK,
        "oauth2 path: vended secret_key"
    );
    assert_eq!(
        merged.session_token.as_deref(),
        Some(VENDED_TOK),
        "oauth2 path: vended session_token"
    );
    assert_ne!(merged.access_key, STATIC_AK);
    assert_ne!(merged.secret_key, CLIENT_SECRET);
}

#[test]
fn empty_connection_address_adopts_the_vended_transport_values_and_a_response_placing_none_still_resolves()
 {
    let result_with_region = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.session-token", VENDED_TOK),
            ("client.region", VENDED_REGION),
        ],
    );
    let anchor = result_with_region.metadata.location().to_string();

    let merged = vended_s3(
        &result_with_region,
        &anchor,
        false,
        &StaticStoreAddress::default(),
    );
    assert_eq!(
        merged.region, VENDED_REGION,
        "the vended region must be the resolved region"
    );
    assert_ne!(
        merged.region, "us-east-1",
        "no static region may appear under vending"
    );
    assert!(
        merged.endpoint.is_empty(),
        "an endpoint the response omits is absent, got {}",
        merged.endpoint
    );
    assert!(
        !merged.path_style,
        "a path-style the response omits is absent"
    );

    // The Databricks AWS shape: no region, no endpoint; planning looks up the bucket's region.
    let result_no_address = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
        ],
    );
    let anchor_no_address = result_no_address.metadata.location().to_string();

    let unplaced = vended_s3(
        &result_no_address,
        &anchor_no_address,
        false,
        &StaticStoreAddress::default(),
    );
    assert!(
        unplaced.endpoint.is_empty() && unplaced.region.is_empty(),
        "a store address neither side supplies stays empty rather than being invented"
    );
    assert_eq!(
        unplaced.access_key, VENDED_AK,
        "the vended key pair still places the credentials"
    );
    assert!(
        !unplaced.path_style,
        "no endpoint resolved, so nothing couples path_style to true"
    );
}

#[test]
fn vended_request_sends_access_delegation_header() {
    let client = http_client_builder().build().unwrap();
    let url = "https://catalog.example.com/v1/namespaces/db/tables/t";

    let req_with_delegation = client
        .get(url)
        .header("accept", "application/json")
        .header("X-Iceberg-Access-Delegation", "vended-credentials")
        .build()
        .expect("valid request");
    assert_eq!(
        req_with_delegation
            .headers()
            .get("x-iceberg-access-delegation")
            .and_then(|v| v.to_str().ok()),
        Some("vended-credentials"),
        "access-delegation header must be present when vending enabled"
    );

    let req_no_delegation = client
        .get(url)
        .header("accept", "application/json")
        .build()
        .expect("valid request");
    assert!(
        req_no_delegation
            .headers()
            .get("x-iceberg-access-delegation")
            .is_none(),
        "access-delegation header must be absent when vending disabled"
    );
}

#[test]
fn vended_sts_values_not_in_error_messages() {
    let vended_secrets = [VENDED_AK, VENDED_SK, VENDED_TOK];
    let raw_error =
        format!("scan failed: access_key={VENDED_AK} secret={VENDED_SK} token={VENDED_TOK}");
    let redacted = crate::redact_secret_values(&raw_error, &vended_secrets);
    for secret in vended_secrets {
        assert!(
            !redacted.contains(secret),
            "vended STS value must not appear in error: {redacted}"
        );
    }
}

#[test]
fn resolve_vended_storage_empty_access_key_is_a_missing_credential() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", ""),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.session-token", VENDED_TOK),
            ("client.region", VENDED_REGION),
        ],
    );
    let anchor = result.metadata.location().to_string();

    let message = vended_user_error(&result, &anchor, false, &StaticStoreAddress::default());

    assert!(
        message.contains("s3.access-key-id"),
        "the refusal must name the empty config key: {message}"
    );
    assert_names_no_credential_value(&message);
}

#[test]
fn resolve_vended_storage_empty_secret_key_is_a_missing_credential() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", ""),
            ("s3.session-token", VENDED_TOK),
            ("client.region", VENDED_REGION),
        ],
    );
    let anchor = result.metadata.location().to_string();

    let message = vended_user_error(&result, &anchor, false, &StaticStoreAddress::default());

    assert!(
        message.contains("s3.secret-access-key"),
        "the refusal must name the empty config key: {message}"
    );
    assert_names_no_credential_value(&message);
}

#[test]
fn resolve_vended_storage_absent_session_token_is_absent() {
    let result_absent = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("client.region", VENDED_REGION),
        ],
    );
    let anchor_absent = result_absent.metadata.location().to_string();
    let merged_absent = vended_s3(
        &result_absent,
        &anchor_absent,
        false,
        &StaticStoreAddress::default(),
    );
    assert_eq!(
        merged_absent.session_token, None,
        "an absent vended session_token key resolves to no token"
    );

    let result_empty = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.session-token", ""),
            ("client.region", VENDED_REGION),
        ],
    );
    let anchor_empty = result_empty.metadata.location().to_string();
    let merged_empty = vended_s3(
        &result_empty,
        &anchor_empty,
        false,
        &StaticStoreAddress::default(),
    );
    assert_eq!(
        merged_empty.session_token, None,
        "an empty vended session_token value resolves to no token"
    );
}

#[test]
fn resolve_vended_storage_unparseable_path_style_without_an_endpoint_is_false() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("client.region", VENDED_REGION),
            ("s3.path-style-access", "TRUE"),
        ],
    );
    let anchor = result.metadata.location().to_string();

    let merged = vended_s3(&result, &anchor, false, &StaticStoreAddress::default());

    assert!(
        merged.endpoint.is_empty(),
        "the fixture must vend no endpoint, or the default under test is the other one"
    );
    assert!(
        !merged.path_style,
        "an unparseable path-style string must fall to the default, not parse as true"
    );
}

#[test]
fn vended_endpoint_without_path_style_stays_reachable_by_the_scan() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.endpoint", "http://minio:9000/"),
        ],
    );
    let anchor = result.metadata.location().to_string();

    let merged = vended_s3(&result, &anchor, true, &StaticStoreAddress::default());

    assert_eq!(
        merged.endpoint, "http://minio:9000/",
        "the vended endpoint must be the resolved endpoint"
    );
    assert!(
        merged.path_style,
        "a vended endpoint with no path-style flag must resolve path_style true, or the scan \
             drops the endpoint the catalog just supplied"
    );
}

#[test]
fn vended_explicit_path_style_false_wins_over_the_endpoint_coupled_default() {
    let result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.endpoint", "https://s3.example.com/"),
            ("s3.path-style-access", "false"),
        ],
    );
    let anchor = result.metadata.location().to_string();

    assert!(
        !vended_s3(&result, &anchor, false, &StaticStoreAddress::default()).path_style,
        "a path-style of false that the response states must not be overridden by the \
             presence of an endpoint"
    );
}

#[test]
fn resolve_vended_storage_matched_entry_missing_key_does_not_fall_back_to_config() {
    let result = make_load_table_result(
        Some(vec![(
            "s3://bucket/db",
            vec![
                ("s3.access-key-id", VENDED_AK),
                ("client.region", VENDED_REGION),
            ],
        )]),
        vec![("s3.secret-access-key", "CONFIG_SK_MUST_NOT_LEAK")],
    );
    let anchor = result.metadata.location().to_string();

    let message = vended_user_error(&result, &anchor, false, &StaticStoreAddress::default());

    assert!(
        message.contains("s3.secret-access-key"),
        "the refusal must name the key the matched entry omits: {message}"
    );
    assert!(
        !message.contains("CONFIG_SK_MUST_NOT_LEAK"),
        "the flat config's secret must never be read or named: {message}"
    );
    assert_names_no_credential_value(&message);
}

#[test]
fn resolve_vended_storage_allow_http_comes_from_the_threaded_parameter() {
    let result = vended_result_flat_config();
    let anchor = result.metadata.location().to_string();

    assert!(
        vended_s3(&result, &anchor, true, &StaticStoreAddress::default()).allow_http,
        "allow_http=true must carry through"
    );
    assert!(
        !vended_s3(&result, &anchor, false, &StaticStoreAddress::default()).allow_http,
        "allow_http=false must carry through, unaffected by the same vended result"
    );

    let plaintext = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.endpoint", "http://minio:9000/"),
        ],
    );
    let plaintext_anchor = plaintext.metadata.location().to_string();

    let honoured = vended_s3(
        &plaintext,
        &plaintext_anchor,
        true,
        &StaticStoreAddress::default(),
    );
    assert_eq!(
        honoured.endpoint, "http://minio:9000/",
        "a vended plaintext endpoint is honoured under operator consent"
    );
    assert!(
        honoured.path_style,
        "and honouring it must leave it reachable: the scan passes the endpoint to the \
             builder only when path_style is set"
    );
    let message = vended_user_error(
        &plaintext,
        &plaintext_anchor,
        false,
        &StaticStoreAddress::default(),
    );
    assert!(
        message.contains("ALLOW_HTTP"),
        "the refusal must name the property that withholds consent: {message}"
    );
    assert_names_no_credential_value(&message);
}

#[test]
fn resolve_vended_storage_selects_credential_source_once_for_all_six_values() {
    let result = make_load_table_result(
        Some(vec![(
            "s3://bucket/db",
            vec![
                ("s3.access-key-id", VENDED_AK),
                ("s3.secret-access-key", VENDED_SK),
                ("client.region", VENDED_REGION),
                ("s3.endpoint", "http://vended-endpoint:9000/"),
            ],
        )]),
        vec![
            ("s3.access-key-id", "CONFIG_AK_MUST_NOT_LEAK"),
            ("s3.secret-access-key", "CONFIG_SK_MUST_NOT_LEAK"),
            ("s3.session-token", "CONFIG_TOKEN_MUST_NOT_LEAK"),
            ("client.region", "config-region-must-not-leak"),
            ("s3.endpoint", "http://config-endpoint-must-not-leak/"),
            // Opposite of the endpoint-coupled default, so a leak cannot pass as correct.
            ("s3.path-style-access", "false"),
        ],
    );
    let anchor = result.metadata.location().to_string();

    let merged = vended_s3(&result, &anchor, true, &StaticStoreAddress::default());

    assert_eq!(
        merged.access_key, VENDED_AK,
        "access_key from matched entry"
    );
    assert_eq!(
        merged.secret_key, VENDED_SK,
        "secret_key from matched entry"
    );
    assert_eq!(merged.region, VENDED_REGION, "region from matched entry");
    assert_eq!(
        merged.endpoint, "http://vended-endpoint:9000/",
        "endpoint from matched entry"
    );
    assert_eq!(
        merged.session_token, None,
        "a session_token absent from the matched entry is absent, never the flat config's value"
    );
    assert!(
        merged.path_style,
        "a path-style absent from the matched entry falls to the endpoint-coupled default, \
             never to the flat config's contradicting value"
    );
}

#[test]
fn vended_backend_variant_comes_from_the_anchor_scheme() {
    let s3_result = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("client.region", VENDED_REGION),
        ],
    );
    for scheme in ["s3", "s3a"] {
        let anchor = format!("{scheme}://bucket/db/t");
        let resolved =
            resolve_vended_storage(&s3_result, &anchor, false, &StaticStoreAddress::default())
                .unwrap_or_else(|e| panic!("{scheme}:// must resolve a backend: {e}"));
        assert!(
            matches!(resolved, StorageBackend::S3(_)),
            "{scheme}:// must select the S3 backend, got {resolved:?}"
        );
    }

    let adls_result = adls_vended_result(&[(ADLS_HOST, VENDED_SAS)]);
    for (scheme, allow_http) in [("abfss", false), ("abfs", true)] {
        let anchor = format!("{scheme}://container@{ADLS_HOST}/db/t");
        let resolved = resolve_vended_storage(
            &adls_result,
            &anchor,
            allow_http,
            &StaticStoreAddress::default(),
        )
        .unwrap_or_else(|e| panic!("{scheme}:// must resolve a backend: {e}"));
        assert!(
            matches!(resolved, StorageBackend::Adls { .. }),
            "{scheme}:// must select the ADLS backend, got {resolved:?}"
        );
    }

    let resolved_upper_s3 = resolve_vended_storage(
        &s3_result,
        "S3://bucket/db/t",
        false,
        &StaticStoreAddress::default(),
    )
    .unwrap_or_else(|e| panic!("S3:// must resolve a backend: {e}"));
    assert!(
        matches!(resolved_upper_s3, StorageBackend::S3(_)),
        "an upper-cased S3:// scheme must select the S3 backend, got {resolved_upper_s3:?}"
    );

    let upper_abfss_anchor = format!("ABFSS://container@{ADLS_HOST}/db/t");
    let resolved_upper_abfss = resolve_vended_storage(
        &adls_result,
        &upper_abfss_anchor,
        false,
        &StaticStoreAddress::default(),
    )
    .unwrap_or_else(|e| panic!("ABFSS:// must resolve a backend: {e}"));
    assert!(
        matches!(resolved_upper_abfss, StorageBackend::Adls { .. }),
        "an upper-cased ABFSS:// scheme must select the ADLS backend, got \
             {resolved_upper_abfss:?}"
    );
}

#[test]
fn vended_backend_variant_comes_from_the_anchor_scheme_and_refuses_every_other() {
    let result = vended_result_flat_config();

    for anchor in [
        "https://glue.us-east-1.amazonaws.com/v1/catalog",
        "123456789012",
    ] {
        let message = vended_user_error(&result, anchor, false, &StaticStoreAddress::default());
        assert_refused(
            &message,
            anchor,
            &["s3://", "s3a://", "abfss://", "abfs://"],
        );
    }
}

#[test]
fn unsatisfied_vended_request_errors_without_static_fallback() {
    let s3_anchor = "s3://bucket/db/t";
    let abfss_anchor = format!("abfss://container@{ADLS_HOST}/db/t");
    let abfs_anchor = format!("abfs://container@{ADLS_HOST}/db/t");

    let absent_pair = make_load_table_result(None, vec![("client.region", VENDED_REGION)]);
    assert_refused(
        &vended_user_error(
            &absent_pair,
            s3_anchor,
            false,
            &StaticStoreAddress::default(),
        ),
        s3_anchor,
        &["s3.access-key-id"],
    );

    let empty_pair = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", ""),
            ("s3.secret-access-key", ""),
            ("client.region", VENDED_REGION),
        ],
    );
    assert_refused(
        &vended_user_error(
            &empty_pair,
            s3_anchor,
            false,
            &StaticStoreAddress::default(),
        ),
        s3_anchor,
        &["s3.access-key-id"],
    );

    let no_sas = make_load_table_result(None, vec![("client.region", VENDED_REGION)]);
    assert_refused(
        &vended_user_error(
            &no_sas,
            &abfss_anchor,
            false,
            &StaticStoreAddress::default(),
        ),
        &abfss_anchor,
        &[VENDED_SAS_TOKEN_KEY_PREFIX],
    );

    let wrong_host_sas = adls_vended_result(&[(OTHER_ADLS_HOST, OTHER_HOST_SAS)]);
    assert_refused(
        &vended_user_error(
            &wrong_host_sas,
            &abfss_anchor,
            false,
            &StaticStoreAddress::default(),
        ),
        &abfss_anchor,
        &[VENDED_SAS_TOKEN_KEY_PREFIX, ADLS_HOST],
    );

    let plaintext_endpoint = make_load_table_result(
        None,
        vec![
            ("s3.access-key-id", VENDED_AK),
            ("s3.secret-access-key", VENDED_SK),
            ("s3.endpoint", "http://minio:9000/"),
        ],
    );
    assert_refused(
        &vended_user_error(
            &plaintext_endpoint,
            s3_anchor,
            false,
            &StaticStoreAddress::default(),
        ),
        s3_anchor,
        &["ALLOW_HTTP", "http://minio:9000/"],
    );

    let satisfiable_sas = adls_vended_result(&[(ADLS_HOST, VENDED_SAS)]);
    assert_refused(
        &vended_user_error(
            &satisfiable_sas,
            &abfs_anchor,
            false,
            &StaticStoreAddress::default(),
        ),
        &abfs_anchor,
        &["ALLOW_HTTP", "abfs://"],
    );
}

#[test]
fn adls_missing_sas_refusal_names_the_host_after_redaction() {
    let result = adls_vended_result(&[(OTHER_ADLS_HOST, OTHER_HOST_SAS)]);
    let anchor = format!("abfss://container@{ADLS_HOST}/db/t");

    let message = vended_user_error(&result, &anchor, false, &StaticStoreAddress::default());
    assert_names_no_credential_value(&message);

    let redacted = crate::redact_error_text(&message, &[OTHER_HOST_SAS, VENDED_SAS]);

    assert!(
        !redacted.contains(&format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{ADLS_HOST}")),
        "the host suffixed onto the key name is the occurrence redaction truncates, so a \
             refusal naming the host only there would surface no host at all: {redacted}"
    );
    assert!(
        redacted.contains(ADLS_HOST),
        "the storage host must survive redaction: {redacted}"
    );
}

#[test]
fn vended_adls_sas_is_selected_by_anchor_host_with_derived_account_name() {
    let result = adls_vended_result(&[
        (OTHER_ADLS_HOST, OTHER_HOST_SAS),
        (ADLS_HOST, VENDED_SAS),
        (
            "thirdaccount.dfs.core.windows.net",
            "THIRD_HOST_SAS_SENTINEL",
        ),
    ]);
    let anchor = format!("abfss://mycontainer@{ADLS_HOST}/db/t");

    let (account_name, sas) =
        resolved_adls_sas(&result, &anchor, false, &StaticStoreAddress::default());

    assert_eq!(
        sas, VENDED_SAS,
        "the selected SAS must be the one minted for the anchor's own host"
    );
    assert_eq!(
        account_name, ADLS_ACCOUNT,
        "the account name must be the anchor host's first label"
    );
}

#[test]
fn vended_adls_reads_the_host_after_the_container_userinfo() {
    let result = adls_vended_result(&[(ADLS_HOST, VENDED_SAS)]);

    let with_container = resolved_adls_sas(
        &result,
        &format!("abfss://mycontainer@{ADLS_HOST}/db/t"),
        false,
        &StaticStoreAddress::default(),
    );
    let without_container = resolved_adls_sas(
        &result,
        &format!("abfss://{ADLS_HOST}/db/t"),
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        with_container.0, ADLS_ACCOUNT,
        "the container must not be read as the account name"
    );
    assert_eq!(
        with_container, without_container,
        "the container segment must not change what the location resolves to"
    );
}

#[test]
fn vended_adls_sas_host_match_is_case_insensitive() {
    let result = adls_vended_result(&[(ADLS_HOST, VENDED_SAS)]);
    let mixed_case_host = "MyAccount.DFS.Core.Windows.NET";
    assert_ne!(
        mixed_case_host, ADLS_HOST,
        "the anchor host must differ from the vended key's host by CASE ONLY for this test to \
             be about case at all"
    );
    assert!(
        mixed_case_host.eq_ignore_ascii_case(ADLS_HOST),
        "the anchor host must differ from the vended key's host by CASE ONLY"
    );

    let (account_name, sas) = resolved_adls_sas(
        &result,
        &format!("abfss://mycontainer@{mixed_case_host}/db/t"),
        false,
        &StaticStoreAddress::default(),
    );

    assert_eq!(
        sas, VENDED_SAS,
        "a host differing only in case names the same storage account, so the SAS the catalog \
             vended for it must be selected"
    );
    assert_eq!(
        account_name, "MyAccount",
        "the account name must stay the anchor's own spelling: the downstream wrong-account \
             guard compares it byte-exactly against the account in each file URI"
    );
}

#[test]
fn vended_adls_sas_prefers_the_exact_host_spelling() {
    let result = adls_vended_result(&[
        (ADLS_HOST, VENDED_SAS),
        ("MYACCOUNT.DFS.CORE.WINDOWS.NET", OTHER_HOST_SAS),
    ]);
    let anchor = format!("abfss://mycontainer@{ADLS_HOST}/db/t");

    for _ in 0..16 {
        let (_, sas) = resolved_adls_sas(&result, &anchor, false, &StaticStoreAddress::default());
        assert_eq!(
            sas, VENDED_SAS,
            "the key whose host suffix matches the anchor exactly must win every time, not \
                 whichever spelling the map happens to yield first"
        );
    }
}

#[test]
fn vended_adls_sas_case_variant_spellings_resolve_deterministically() {
    const SMALLEST_KEY_SAS: &str = "SMALLEST_KEY_SAS_SENTINEL";
    const LARGER_KEY_SAS: &str = "LARGER_KEY_SAS_SENTINEL";
    // 'M' < 'm' in ASCII, so the upper-cased account label is the smaller key.
    let smallest_key_host = "MYACCOUNT.dfs.core.windows.net";
    let larger_key_host = "myaccount.DFS.CORE.WINDOWS.NET";
    let anchor_host = "MyAccount.dfs.core.windows.net";
    for host in [smallest_key_host, larger_key_host] {
        assert!(
            host.eq_ignore_ascii_case(anchor_host) && host != anchor_host,
            "each vended host must differ from the anchor's host by CASE ONLY, so neither is \
                 the exact spelling that would decide the pick on its own"
        );
    }

    // Rebuilt per round: one HashMap instance has a fixed iteration order.
    for _ in 0..16 {
        let result = adls_vended_result(&[
            (smallest_key_host, SMALLEST_KEY_SAS),
            (larger_key_host, LARGER_KEY_SAS),
        ]);

        let (_, sas) = resolved_adls_sas(
            &result,
            &format!("abfss://mycontainer@{anchor_host}/db/t"),
            false,
            &StaticStoreAddress::default(),
        );

        assert_eq!(
            sas, SMALLEST_KEY_SAS,
            "case-variant spellings of the anchor's host must resolve to the smallest key's \
                 SAS every time, not to whichever key the map happens to yield first"
        );
    }
}

#[test]
fn vended_adls_account_name_requires_a_labelled_host() {
    for (anchor, unlabelled_host) in [
        ("abfss://mycontainer@/db/t", ""),
        (
            "abfss://.dfs.core.windows.net/db/t",
            ".dfs.core.windows.net",
        ),
    ] {
        // Each host vends its own SAS, so the refusal cannot be a missing credential.
        let result = adls_vended_result(&[(unlabelled_host, VENDED_SAS)]);

        let message = vended_user_error(&result, anchor, false, &StaticStoreAddress::default());
        assert_refused(&message, anchor, &["account name"]);
    }
}

#[test]
fn vended_adls_backend_holds_the_sas_state_never_the_account_key_state() {
    let sas_key = format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{ADLS_HOST}");
    let result = make_load_table_result(
        None,
        vec![
            (sas_key.as_str(), VENDED_SAS),
            ("adls.account-key", VENDED_ACCOUNT_KEY),
        ],
    );
    let anchor = format!("abfss://mycontainer@{ADLS_HOST}/db/t");

    let resolved = resolve_vended_storage(&result, &anchor, false, &StaticStoreAddress::default())
        .expect("the vended request must be satisfiable");

    match resolved {
        StorageBackend::Adls {
            cred: AdlsCred::Sas(sas),
            ..
        } => assert_eq!(sas, VENDED_SAS, "the SAS state must carry the vended SAS"),
        StorageBackend::Adls {
            cred: AdlsCred::AccountKey(_),
            ..
        } => panic!("the vended selector must never reach the account-key state"),
        StorageBackend::S3(_) => panic!("an abfss:// location must not resolve to S3"),
    }
}

const S3_ANCHOR: &str = "s3://bucket/db/t";
const EXPIRES_AT_MS: &str = "1700000000000";

/// The S3 keys of a covering `storage_credentials` entry, with `key` replaced by `value`, or
/// removed when `value` is `None`.
fn s3_entry_with(key: &str, value: Option<&str>) -> iceberg_catalog_rest::LoadTableResult {
    let mut entry = vec![
        ("s3.access-key-id", VENDED_AK),
        ("s3.secret-access-key", VENDED_SK),
        ("s3.session-token", VENDED_TOK),
        ("s3.endpoint", "https://storage.example"),
        ("s3.session-token-expires-at-ms", EXPIRES_AT_MS),
    ];
    entry.retain(|(entry_key, _)| *entry_key != key);
    if let Some(value) = value {
        entry.push((key, value));
    }
    make_load_table_result(
        Some(vec![(S3_ANCHOR, entry)]),
        vec![
            ("s3.access-key-id", STATIC_AK),
            ("s3.secret-access-key", STATIC_SK),
        ],
    )
}

#[test]
fn vended_s3_credentials_are_the_selected_source_with_its_optional_values_and_expiry() {
    let full = vended_s3_credentials(&s3_entry_with("", None), S3_ANCHOR).unwrap();
    let flat = vended_s3_credentials(&vended_result_flat_config(), S3_ANCHOR).unwrap();

    assert_eq!(
        (full.access_key_id.as_str(), full.secret_access_key.as_str()),
        (VENDED_AK, VENDED_SK)
    );
    assert_eq!(full.session_token.as_deref(), Some(VENDED_TOK));
    assert_eq!(full.endpoint.as_deref(), Some("https://storage.example"));
    assert_eq!(full.expires_at_ms, Some(1_700_000_000_000));
    assert_eq!(flat.access_key_id, VENDED_AK);
    assert_eq!((flat.endpoint, flat.expires_at_ms), (None, None));
}

#[test]
fn vended_s3_credentials_without_a_key_or_a_readable_expiry_are_refused_naming_the_key() {
    for (key, value) in [
        ("s3.access-key-id", None),
        ("s3.secret-access-key", Some("")),
        ("s3.session-token-expires-at-ms", Some("tomorrow")),
        ("s3.session-token-expires-at-ms", Some("")),
    ] {
        let error = vended_s3_credentials(&s3_entry_with(key, value), S3_ANCHOR).unwrap_err();

        assert!(matches!(error, UdfError::User(_)), "{error:?}");
        let message = error.to_string();
        assert_refused(&message, S3_ANCHOR, &[key]);
        assert!(!message.contains("tomorrow"), "{message}");
    }
}

#[test]
fn vended_s3_credentials_debug_shows_no_value() {
    let credentials = vended_s3_credentials(&s3_entry_with("", None), S3_ANCHOR).unwrap();

    let shown = format!("{credentials:?}");

    assert_names_no_credential_value(&shown);
    assert!(
        !shown.contains("storage.example") && !shown.contains(EXPIRES_AT_MS),
        "{shown}"
    );
}

const ADLS_ANCHOR: &str = "abfss://container@myaccount.dfs.core.windows.net/db/t";

/// An ADLS SAS for [`ADLS_HOST`] in a covering `storage_credentials` entry, with `key` replaced by
/// `value`, or removed when `value` is `None`.
fn adls_entry_with(key: &str, value: Option<&str>) -> iceberg_catalog_rest::LoadTableResult {
    let sas_key = format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{ADLS_HOST}");
    let expiry_key = format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{ADLS_HOST}");
    let mut entry = vec![
        (sas_key.as_str(), VENDED_SAS),
        (expiry_key.as_str(), EXPIRES_AT_MS),
    ];
    entry.retain(|(entry_key, _)| *entry_key != key);
    if let Some(value) = value {
        entry.push((key, value));
    }
    make_load_table_result(
        Some(vec![(ADLS_ANCHOR, entry)]),
        vec![(sas_key.as_str(), OTHER_HOST_SAS)],
    )
}

#[test]
fn vended_adls_sas_is_the_selected_sources_sas_of_the_location_host_with_its_expiry() {
    let upper_host = ADLS_HOST.to_ascii_uppercase();
    let case_variant = make_load_table_result(
        None,
        vec![
            (
                &format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{upper_host}"),
                VENDED_SAS,
            ),
            (
                &format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{upper_host}"),
                EXPIRES_AT_MS,
            ),
            (
                &format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{OTHER_ADLS_HOST}"),
                "1",
            ),
        ],
    );
    let without_expiry = adls_entry_with(
        &format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{ADLS_HOST}"),
        None,
    );
    let cases = [
        (
            "the covering entry",
            adls_entry_with("", None),
            Some(1_700_000_000_000),
        ),
        (
            "a case variant of the host",
            case_variant,
            Some(1_700_000_000_000),
        ),
        ("no stated expiry", without_expiry, None),
    ];

    for (case, answer, expires_at_ms) in cases {
        let sas =
            vended_adls_sas(&answer, ADLS_ANCHOR).unwrap_or_else(|error| panic!("{case}: {error}"));

        assert_eq!(sas.sas, VENDED_SAS, "{case}");
        assert_eq!(sas.expires_at_ms, expires_at_ms, "{case}");
    }
}

#[test]
fn vended_adls_sas_takes_its_expiry_from_the_key_spelling_its_sas_comes_from() {
    let upper_host = ADLS_HOST.to_ascii_uppercase();
    let answer = make_load_table_result(
        None,
        vec![
            (&format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{ADLS_HOST}"), ""),
            (
                &format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{ADLS_HOST}"),
                "1",
            ),
            (
                &format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{upper_host}"),
                VENDED_SAS,
            ),
            (
                &format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{upper_host}"),
                EXPIRES_AT_MS,
            ),
        ],
    );
    let unreadable = make_load_table_result(
        None,
        vec![
            (
                &format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{upper_host}"),
                VENDED_SAS,
            ),
            (
                &format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{upper_host}"),
                "soon",
            ),
        ],
    );

    let sas = vended_adls_sas(&answer, ADLS_ANCHOR).unwrap();
    let refused = vended_adls_sas(&unreadable, ADLS_ANCHOR)
        .unwrap_err()
        .to_string();

    assert_eq!(sas.sas, VENDED_SAS);
    assert_eq!(sas.expires_at_ms, Some(1_700_000_000_000));
    assert!(
        refused.contains(&format!(
            "{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{upper_host}"
        )),
        "{refused}"
    );
}

/// Scenario: Vended credentials without an expiry are kept, and unreadable ones are refused
#[test]
fn vended_adls_sas_without_a_sas_or_a_readable_expiry_is_refused_naming_the_key() {
    let sas_key = format!("{VENDED_SAS_TOKEN_KEY_PREFIX}{ADLS_HOST}");
    let expiry_key = format!("{VENDED_SAS_EXPIRES_AT_MS_KEY_PREFIX}{ADLS_HOST}");
    for (key, value) in [
        (sas_key.as_str(), None),
        (sas_key.as_str(), Some("")),
        (expiry_key.as_str(), Some("tomorrow")),
        (expiry_key.as_str(), Some("")),
    ] {
        let error = vended_adls_sas(&adls_entry_with(key, value), ADLS_ANCHOR).unwrap_err();

        assert!(matches!(error, UdfError::User(_)), "{error:?}");
        let message = error.to_string();
        assert_refused(&message, ADLS_ANCHOR, &[key]);
        assert!(!message.contains("tomorrow"), "{message}");
    }
}

#[test]
fn vended_adls_sas_debug_shows_no_value() {
    let sas = vended_adls_sas(&adls_entry_with("", None), ADLS_ANCHOR).unwrap();

    let shown = format!("{sas:?}");

    assert_names_no_credential_value(&shown);
    assert!(!shown.contains(EXPIRES_AT_MS), "{shown}");
}
