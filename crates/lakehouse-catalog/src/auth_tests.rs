use super::*;
use crate::expiring::system_clock;
use crate::redaction::{redact_credentials, redact_secret_values};
use crate::test_support::*;

/// Scenario: OAuth2 client credentials drive the catalog client-credentials grant
#[tokio::test]
async fn oauth2_grant_built_from_client_credentials() {
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind failed");
    let addr: SocketAddr = listener.local_addr().expect("local_addr");
    let port = addr.port();

    let catalog_uri = format!("http://127.0.0.1:{port}");
    let mut creds = creds_no_auth();
    creds.client_id = Some("my-client-id".into());
    creds.client_secret = Some(CLIENT_SECRET.into());
    creds.scope = Some("catalog-read".into());

    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buf = vec![0u8; 4096];
        let n = stream.read(&mut buf).await.expect("read");
        let request = String::from_utf8_lossy(&buf[..n]).to_string();

        assert!(
            request.contains("grant_type=client_credentials"),
            "grant_type must be client_credentials"
        );
        assert!(
            request.contains("client_id=my-client-id"),
            "client_id must be present"
        );
        let has_secret = request.contains(CLIENT_SECRET);
        let has_scope = request.contains("scope=catalog-read");
        let body = format!(
            r#"{{"access_token":"{OAUTH_ACCESS_TOKEN}","token_type":"Bearer","expires_in":3600}}"#
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(response.as_bytes()).await.expect("write");
        assert!(has_secret, "client_secret must be in POST body");
        assert!(has_scope, "scope must be in POST body when supplied");
    });

    let http = CatalogHttp::new();
    let auth = resolve_catalog_auth(&http, &catalog_uri, &creds, system_clock())
        .await
        .expect("grant must succeed");

    let (builder, carried) = auth
        .apply(
            crate::client_options::http_client_builder()
                .build()
                .unwrap()
                .get("http://catalog.example/v1/config"),
        )
        .await
        .expect("a seeded token needs no renewal");
    assert_eq!(
        carried.as_deref(),
        Some(OAUTH_ACCESS_TOKEN),
        "returned access_token must match server response"
    );
    let request = builder.build().expect("request builds");
    assert_eq!(
        request.headers()["authorization"],
        format!("Bearer {OAUTH_ACCESS_TOKEN}")
    );
}

#[tokio::test]
async fn oauth2_grant_transport_failure_names_its_cause() {
    let mut creds = creds_no_auth();
    creds.client_id = Some("client-id-sentinel".into());
    creds.client_secret = Some(CLIENT_SECRET.into());

    let http = CatalogHttp::with_policy(SHORT_POLICY);
    let err = resolve_catalog_auth(&http, CLOSED_PORT_URI, &creds, system_clock())
        .await
        .err()
        .expect("a closed token endpoint must fail the grant");

    let msg = err.to_string();
    assert!(
        msg.starts_with("OAuth2 token request failed: ") && msg.contains(CLOSED_PORT_CAUSE),
        "{msg}"
    );
    assert!(!msg.contains(CLIENT_SECRET), "{msg}");
}

#[tokio::test]
async fn an_oauth2_token_url_without_a_scheme_names_the_parse_cause() {
    let mut creds = creds_no_auth();
    creds.client_id = Some("client-id".into());
    creds.client_secret = Some(CLIENT_SECRET.into());
    creds.oauth2_server_uri = Some("not-a-url".into());

    let err = resolve_catalog_auth(&CatalogHttp::new(), CLOSED_PORT_URI, &creds, system_clock())
        .await
        .err()
        .expect("an unparseable token URL must fail the grant");

    let msg = err.to_string();
    assert!(msg.contains("relative URL without a base"), "{msg}");
    assert!(!msg.contains(CLIENT_SECRET), "{msg}");
}

/// Scenario: Both catalog kinds redact catalog request errors through one credential set
#[test]
fn redact_catalog_auth_error_strips_client_id_oauth_uri_scope() {
    const CLIENT_ID_SENTINEL: &str = "MY_CLIENT_ID_SENTINEL";
    const OAUTH_URI_SENTINEL: &str = "https://auth-server-sentinel.example/token";
    const SCOPE_SENTINEL: &str = "MY_SCOPE_SENTINEL_VALUE";

    let mut creds = creds_no_auth();
    creds.client_id = Some(CLIENT_ID_SENTINEL.into());
    creds.oauth2_server_uri = Some(OAUTH_URI_SENTINEL.into());
    creds.scope = Some(SCOPE_SENTINEL.into());

    let raw = format!(
        "catalog error: client_id={CLIENT_ID_SENTINEL} uri={OAUTH_URI_SENTINEL} scope={SCOPE_SENTINEL}"
    );

    let redacted = redact_catalog_auth_error(&raw, &creds, None);

    assert!(
        !redacted.contains(CLIENT_ID_SENTINEL),
        "client_id must be redacted: {redacted}"
    );
    assert!(
        !redacted.contains(OAUTH_URI_SENTINEL),
        "oauth2_server_uri must be redacted: {redacted}"
    );
    assert!(
        !redacted.contains(SCOPE_SENTINEL),
        "scope must be redacted: {redacted}"
    );
}

/// Scenario: Both catalog kinds redact catalog request errors through one credential set
#[test]
fn redact_catalog_auth_error_strips_a_bearer_that_contains_a_credential_field() {
    const BEARER: &str = "head-all-apis-tail";

    let mut creds = creds_no_auth();
    creds.scope = Some("all-apis".into());

    let redacted = redact_catalog_auth_error(&format!("rejected {BEARER}"), &creds, Some(BEARER));

    assert_eq!(redacted, "rejected [REDACTED]");
}

#[test]
fn auth_error_sites_apply_the_value_pass_first() {
    const SAS_SHAPED_TOKEN: &str = "sv=2023-11-03&sp=rwdlacx&sig=SIG_VALUE";

    let mut creds = creds_no_auth();
    creds.token = Some(SAS_SHAPED_TOKEN.into());

    let raw = format!("upstream error echoed {SAS_SHAPED_TOKEN}");
    let redacted = redact_catalog_auth_error(&raw, &creds, None);

    assert!(
        !redacted.contains(SAS_SHAPED_TOKEN),
        "the whole token literal must be gone: {redacted}"
    );
    assert!(
        !redacted.contains("sp=rwdlacx"),
        "the permission field preceding `sig=` must not survive a label-first mangling: \
         {redacted}"
    );

    let inverted = redact_secret_values(&redact_credentials(&raw), &[SAS_SHAPED_TOKEN]);
    assert!(
        inverted.contains("sp=rwdlacx"),
        "the inverted composition is expected to leak the permission field, pinning that \
         `redact_catalog_auth_error` no longer uses it: {inverted}"
    );
}

#[tokio::test]
async fn resolve_catalog_auth_selects_one_strategy_per_non_network_shape() {
    let http = CatalogHttp::new();

    let mut sigv4_creds = creds_no_auth();
    sigv4_creds.use_sigv4 = true;
    let auth = resolve_catalog_auth(
        &http,
        "https://catalog.example.com",
        &sigv4_creds,
        system_clock(),
    )
    .await
    .expect("sigv4 resolution must not fail");
    assert!(
        matches!(&auth, CatalogAuth::Sigv4 { region, .. } if region == "us-east-1"),
        "use_sigv4 must resolve to CatalogAuth::Sigv4 carrying the stated region"
    );

    let mut bearer_creds = creds_no_auth();
    bearer_creds.token = Some(BEARER_TOK.into());
    let auth = resolve_catalog_auth(
        &http,
        "https://catalog.example.com",
        &bearer_creds,
        system_clock(),
    )
    .await
    .expect("bearer resolution must not fail");
    match auth {
        CatalogAuth::Bearer(token) => assert_eq!(
            token, BEARER_TOK,
            "static token must be carried into CatalogAuth::Bearer verbatim"
        ),
        _ => panic!("a non-empty static token must resolve to CatalogAuth::Bearer"),
    }

    let no_auth_creds = creds_no_auth();
    let auth = resolve_catalog_auth(
        &http,
        "https://catalog.example.com",
        &no_auth_creds,
        system_clock(),
    )
    .await
    .expect("no-auth resolution must not fail");
    assert!(
        matches!(auth, CatalogAuth::None),
        "no auth fields supplied must resolve to CatalogAuth::None"
    );
}

fn sigv4_creds_stating_region(region: &str) -> ConnectionCreds {
    let mut creds = creds_no_auth();
    creds.use_sigv4 = true;
    creds.region = region.into();
    creds
}

#[tokio::test]
async fn sigv4_auth_refuses_without_signing_region() {
    let http = CatalogHttp::new();
    let creds = sigv4_creds_stating_region("");

    let Err(UdfError::User(msg)) = resolve_catalog_auth(
        &http,
        "https://catalog.example.com/iceberg",
        &creds,
        system_clock(),
    )
    .await
    else {
        panic!("a SigV4 CONNECTION with no signing region must be refused as a user error");
    };

    assert_eq!(msg, crate::sigv4::MISSING_SIGNING_REGION);
}

#[tokio::test]
async fn resolve_catalog_auth_is_unauthenticated_for_the_validation_rejected_shape() {
    let http = CatalogHttp::new();
    let mut creds = creds_no_auth();
    creds.token = Some(BEARER_TOK.into());
    creds.client_id = Some("client-id-sentinel".into());
    creds.client_secret = Some(CLIENT_SECRET.into());

    let auth = resolve_catalog_auth(&http, "http://127.0.0.1:1", &creds, system_clock())
        .await
        .expect(
            "a validation-rejected token+pair shape must resolve without contacting the network",
        );

    assert!(
        matches!(auth, CatalogAuth::None),
        "a validation-rejected token+pair shape must classify as unauthenticated"
    );
}

#[test]
fn a_grant_answer_becomes_a_lease_on_the_clock_that_read_now() {
    const NOW_MS: u64 = 1_000;
    let answer = |expires_in: serde_json::Value| {
        let mut body = serde_json::json!({"access_token": "tok"});
        if !expires_in.is_null() {
            body["expires_in"] = expires_in;
        }
        body
    };
    for (expires_in, require_expiry, expected) in [
        (serde_json::json!(120), false, Some(Some(121_000))),
        (serde_json::json!(120), true, Some(Some(121_000))),
        (serde_json::json!(30), true, Some(Some(31_000))),
        (serde_json::Value::Null, false, Some(None)),
        (serde_json::Value::Null, true, None),
        (serde_json::json!(0), false, Some(None)),
        (serde_json::json!(0), true, None),
    ] {
        let lease = lease_from_grant_answer(&answer(expires_in.clone()), NOW_MS, require_expiry);

        match expected {
            Some(expires_at_ms) => {
                let lease = lease.unwrap();
                assert_eq!(lease.value, "tok");
                assert_eq!(lease.expires_at_ms, expires_at_ms, "{expires_in}");
            }
            None => assert_eq!(
                lease.err().unwrap(),
                GrantAnswerError::NoUsableExpiry,
                "{expires_in}"
            ),
        }
    }
    for body in [
        serde_json::json!({}),
        serde_json::json!({"access_token": ""}),
    ] {
        assert_eq!(
            lease_from_grant_answer(&body, NOW_MS, false).err().unwrap(),
            GrantAnswerError::NoAccessToken
        );
    }
}
