use super::*;
use crate::storage::StaticStoreAddress;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const WAREHOUSE_ID: &str = "5c25f9c4-be40-11f1-a87d-17102559a460";
const PRINCIPAL: &str = "oidc~lakehouse-reader-a@corp.net";

fn recorded(text: &str) -> Value {
    let text = text
        .replace("<warehouse-id>", WAREHOUSE_ID)
        .replace("<principal:lakehouse-reader-a>", PRINCIPAL);
    serde_json::from_str(&text).expect("a fixture is one JSON object")
}

fn iceberg<'a>(tables: &[&'a str]) -> Vec<CheckedTable<'a>> {
    tables.iter().copied().map(CheckedTable::Iceberg).collect()
}

/// Scenario: One batch-check per pushdown decides every table that no earlier pushdown of the statement checked
#[test]
fn a_generic_table_is_checked_as_a_generic_table_operation_beside_an_iceberg_table() {
    let tables = [
        CheckedTable::Generic("ns.delta_t"),
        CheckedTable::Iceberg("ns.ice"),
    ];

    let json =
        serde_json::to_value(build_batch_check(PRINCIPAL, &tables, WAREHOUSE_ID).unwrap()).unwrap();

    assert_eq!(
        json["checks"][0]["operation"],
        json!({"generic-table": {
            "warehouse-id": WAREHOUSE_ID,
            "namespace": ["ns"],
            "table": "delta_t",
            "action": {"action": "read_data"}
        }})
    );
    assert_eq!(
        json["checks"][1]["operation"],
        json!({"table": {
            "warehouse-id": WAREHOUSE_ID,
            "namespace": ["ns"],
            "table": "ice",
            "action": {"action": "read_data"}
        }})
    );
}

#[test]
fn the_request_equals_the_one_recorded_from_lakekeeper() {
    let fixture = recorded(include_str!(
        "../tests/fixtures/lakekeeper/batch-check/allowed.json"
    ));

    let request =
        build_batch_check(PRINCIPAL, &iceberg(&["authz.authz_alpha"]), WAREHOUSE_ID).unwrap();

    assert_eq!(serde_json::to_value(request).unwrap(), fixture["request"]);
}

#[test]
fn each_table_gets_its_own_check_id_and_a_nested_namespace_is_split() {
    let request = build_batch_check(PRINCIPAL, &iceberg(&["a.b.t", "c.u"]), WAREHOUSE_ID).unwrap();

    let json = serde_json::to_value(request).unwrap();
    let ids: Vec<&str> = json["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|check| check["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["read-data", "read-data-1"]);
    assert_eq!(
        json["checks"][0]["operation"]["table"]["namespace"],
        json!(["a", "b"])
    );
}

#[test]
fn a_table_without_a_namespace_is_refused() {
    assert!(build_batch_check(PRINCIPAL, &iceberg(&["bare"]), WAREHOUSE_ID).is_err());
}

#[test]
fn repeated_tables_are_checked_once_in_first_seen_order() {
    assert_eq!(
        distinct_in_first_seen_order(&iceberg(&["a.t", "b.u", "a.t"])),
        iceberg(&["a.t", "b.u"])
    );
}

/// Scenario: A denied table refuses the whole query
#[test]
fn recorded_answers_read_as_allowed_or_denied() {
    for (text, allowed) in [
        (
            include_str!("../tests/fixtures/lakekeeper/batch-check/allowed.json"),
            true,
        ),
        (
            include_str!("../tests/fixtures/lakekeeper/batch-check/denied.json"),
            false,
        ),
    ] {
        let body = recorded(text)["response"]["body"].to_string();

        let decisions = read_decisions(&iceberg(&["authz.authz_alpha"]), &body).unwrap();

        assert_eq!(decisions[0].allowed, allowed);
    }
}

#[test]
fn an_answer_is_read_only_when_it_holds_one_boolean_per_check() {
    let tables = ["a.t", "b.u"];
    let good = json!({"results": [
        {"id": "read-data", "allowed": true},
        {"id": "read-data-1", "allowed": false}
    ]});
    let decisions = read_decisions(&iceberg(&tables), &good.to_string()).unwrap();
    assert_eq!(
        decisions.iter().map(|d| d.allowed).collect::<Vec<_>>(),
        [true, false]
    );

    let missing = json!({"results": [{"id": "read-data", "allowed": true}]});
    let duplicate = json!({"results": [
        {"id": "read-data", "allowed": true},
        {"id": "read-data", "allowed": true}
    ]});
    let not_boolean = json!({"results": [
        {"id": "read-data", "allowed": "yes"},
        {"id": "read-data-1", "allowed": true}
    ]});
    for body in [missing, duplicate, not_boolean, json!({"error": {}})] {
        assert!(
            read_decisions(&iceberg(&tables), &body.to_string()).is_none(),
            "{body}"
        );
    }
}

#[test]
fn a_cannot_inspect_refusal_names_the_missing_privilege() {
    let fixture = recorded(include_str!(
        "../tests/fixtures/lakekeeper/batch-check/cannot-inspect.json"
    ));
    let body = fixture["response"]["body"].to_string();

    let UdfError::User(message) = refusal("http://lk/management", 403, &body) else {
        panic!("expected a user error");
    };

    assert!(message.contains("can_read_assignments"), "{message}");
}

#[test]
fn the_management_url_replaces_the_trailing_catalog_segment() {
    assert_eq!(
        lakekeeper_management_url("https://lk.example:8181/catalog/").unwrap(),
        "https://lk.example:8181/management"
    );
}

#[test]
fn a_catalog_uri_without_a_trailing_catalog_segment_is_refused() {
    for uri in [
        "https://lk.example/api/v1",
        "https://lk.example/catalog?x=1",
        "https://lk.example/catalog#/catalog",
    ] {
        assert!(lakekeeper_management_url(uri).is_err(), "{uri}");
    }
}

async fn check_against(
    status: u16,
    body: String,
    tables: &[&str],
) -> Result<Vec<TableReadDecision>, UdfError> {
    let (uri, _) = crate::test_support::spawn_server("application/json", move |request| {
        if request.starts_with("GET /catalog/v1/config") {
            (
                200,
                format!(r#"{{"defaults":{{"prefix":"{WAREHOUSE_ID}"}}}}"#),
            )
        } else {
            (status, body.clone())
        }
    })
    .await;
    let creds = ConnectionCreds {
        token: Some("tok".into()),
        ..crate::test_support::base_creds()
    };
    let catalog_uri = format!("{uri}/catalog");
    let session = CatalogSession::resolve(&catalog_uri, "wh", None, &creds).await?;
    lakekeeper_batch_check(&session, PRINCIPAL, &iceberg(tables), &creds).await
}

fn recorded_response(text: &str) -> (u16, String) {
    let fixture = recorded(text);
    let status = fixture["response"]["status"].as_u64().unwrap() as u16;
    (status, fixture["response"]["body"].to_string())
}

#[tokio::test]
async fn recorded_lakekeeper_answers_become_decisions_or_errors() {
    let tables = ["authz.authz_alpha"];
    let (status, body) = recorded_response(include_str!(
        "../tests/fixtures/lakekeeper/batch-check/allowed.json"
    ));
    let decisions = check_against(status, body, &tables).await.unwrap();
    assert!(decisions[0].allowed);

    let (status, body) = recorded_response(include_str!(
        "../tests/fixtures/lakekeeper/batch-check/denied.json"
    ));
    assert!(!check_against(status, body, &tables).await.unwrap()[0].allowed);

    let (status, body) = recorded_response(include_str!(
        "../tests/fixtures/lakekeeper/batch-check/cannot-inspect.json"
    ));
    let UdfError::User(message) = check_against(status, body, &tables).await.unwrap_err() else {
        panic!("expected a user error");
    };
    assert!(
        message.contains("/management/v1/action/batch-check"),
        "{message}"
    );
    assert!(message.contains("can_read_assignments"), "{message}");
}

#[tokio::test]
async fn an_answer_that_is_not_a_batch_check_answer_is_never_an_allow() {
    for (status, body) in [(200, "{}"), (500, "boom")] {
        let result = check_against(status, body.into(), &["a.t"]).await;

        let UdfError::User(message) = result.unwrap_err() else {
            panic!("expected a user error");
        };
        assert!(message.contains("must be a Lakekeeper") || message.contains("Lakekeeper server"));
    }
}

#[tokio::test]
async fn no_tables_need_no_batch_check() {
    assert!(
        check_against(500, String::new(), &[])
            .await
            .unwrap()
            .is_empty()
    );
}

/// Scenario: Every catalog request kind is bounded and retried
#[tokio::test]
async fn a_batch_check_answered_503_once_succeeds_at_the_second_attempt() {
    let tables = ["authz.authz_alpha"];
    let (status, body) = recorded_response(include_str!(
        "../tests/fixtures/lakekeeper/batch-check/allowed.json"
    ));
    let attempts = AtomicUsize::new(0);
    let (uri, requests) = crate::test_support::spawn_server("application/json", move |request| {
        if request.starts_with("GET /catalog/v1/config") {
            return (
                200,
                format!(r#"{{"defaults":{{"prefix":"{WAREHOUSE_ID}"}}}}"#),
            );
        }
        match attempts.fetch_add(1, Ordering::SeqCst) {
            0 => (503, "{\"error\":\"busy\"}".into()),
            _ => (status, body.clone()),
        }
    })
    .await;
    let creds = ConnectionCreds {
        token: Some("tok".into()),
        ..crate::test_support::base_creds()
    };
    let catalog_uri = format!("{uri}/catalog");
    let session = CatalogSession::resolve(&catalog_uri, "wh", None, &creds)
        .await
        .expect("the config lookup succeeds");

    let decisions = lakekeeper_batch_check(&session, PRINCIPAL, &iceberg(&tables), &creds)
        .await
        .expect("a 503 on the batch-check is retried to success");

    assert!(decisions[0].allowed);
    let posts = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.starts_with("POST"))
        .count();
    assert_eq!(posts, 2);
}

/// A Lakekeeper stand-in: namespace `ns` holds one Iceberg table, two generic tables over two
/// pages, and a child namespace `ns.sub` with one generic table.
async fn generic_catalog(
    load: impl Fn(&str) -> (u16, String) + Send + 'static,
) -> (CatalogSession, ConnectionCreds, Arc<Mutex<Vec<String>>>) {
    let (uri, requests) = crate::test_support::spawn_server("application/json", move |request| {
        let line = request.lines().next().unwrap_or_default();
        let path = line.split(' ').nth(1).unwrap_or_default();
        match path {
            "/catalog/v1/config?warehouse=wh" => (
                200,
                format!(r#"{{"defaults":{{"prefix":"{WAREHOUSE_ID}"}}}}"#),
            ),
            p if p.starts_with("/catalog/v1/") && p.contains("/namespaces?parent=ns%1Fsub") => {
                (200, r#"{"namespaces":[]}"#.into())
            }
            p if p.starts_with("/catalog/v1/") && p.contains("/namespaces?parent=ns") => {
                (200, r#"{"namespaces":[["ns","sub"]]}"#.into())
            }
            p if p.ends_with("/namespaces/ns/tables") => (
                200,
                r#"{"identifiers":[{"namespace":["ns"],"name":"ice"}]}"#.into(),
            ),
            p if p.ends_with("/namespaces/ns%1Fsub/tables") => {
                (200, r#"{"identifiers":[]}"#.into())
            }
            p if p.starts_with(&format!("/lakekeeper/v1/{WAREHOUSE_ID}/namespaces/ns/generic-tables?pageToken=")) => (
                200,
                r#"{"identifiers":[{"namespace":["ns"],"name":"lance_t","format":"lance"}]}"#.into(),
            ),
            p if p == format!("/lakekeeper/v1/{WAREHOUSE_ID}/namespaces/ns/generic-tables") => (
                200,
                r#"{"identifiers":[{"namespace":["ns"],"name":"delta_t","format":"delta","id":"x"}],"next-page-token":"p2"}"#.into(),
            ),
            p if p == format!("/lakekeeper/v1/{WAREHOUSE_ID}/namespaces/ns%1Fsub/generic-tables") => (
                200,
                r#"{"identifiers":[{"namespace":["ns","sub"],"name":"no_format","format":null}]}"#.into(),
            ),
            p if p.contains("/generic-tables/") => load(request),
            _ => (500, format!("unexpected request {path}")),
        }
    })
    .await;
    let creds = ConnectionCreds {
        warehouse: "wh".into(),
        token: Some("tok".into()),
        use_vended_credentials: true,
        ..crate::test_support::base_creds()
    };
    let session = CatalogSession::resolve(&format!("{uri}/catalog"), "wh", None, &creds)
        .await
        .expect("the stand-in answers /v1/config");
    (session, creds, requests)
}

fn ident(namespace: &[&str], name: &str) -> CatalogTableIdent {
    CatalogTableIdent {
        namespace: namespace.iter().map(ToString::to_string).collect(),
        name: name.into(),
    }
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[tokio::test]
async fn one_walk_lists_the_iceberg_and_the_generic_tables_of_every_namespace() {
    let (session, creds, _) = generic_catalog(|_| (500, String::new())).await;

    let listing = list_lakekeeper_tables(&session, &["ns".into()], &creds, NonZeroUsize::MIN)
        .await
        .expect("the listing succeeds");

    assert_eq!(listing.iceberg, vec![ident(&["ns"], "ice")]);
    assert_eq!(
        listing.generic,
        vec![
            GenericTableIdent {
                ident: ident(&["ns"], "delta_t"),
                format: Some("delta".into())
            },
            GenericTableIdent {
                ident: ident(&["ns"], "lance_t"),
                format: Some("lance".into())
            },
            GenericTableIdent {
                ident: ident(&["ns", "sub"], "no_format"),
                format: None
            },
        ]
    );
}

/// Scenario: A catalog without the generic-table API fails the request
#[tokio::test]
async fn a_failed_generic_listing_names_the_url_and_the_api_without_the_token() {
    let (uri, _) = crate::test_support::spawn_server("application/json", |request| {
        if request.starts_with("GET /catalog/v1/config") {
            (
                200,
                format!(r#"{{"defaults":{{"prefix":"{WAREHOUSE_ID}"}}}}"#),
            )
        } else if request.contains("/generic-tables") {
            (404, "no route".into())
        } else if request.contains("parent=") {
            (200, r#"{"namespaces":[]}"#.into())
        } else {
            (200, r#"{"identifiers":[]}"#.into())
        }
    })
    .await;
    let creds = ConnectionCreds {
        token: Some("tok-secret".into()),
        ..crate::test_support::base_creds()
    };
    let session = CatalogSession::resolve(&format!("{uri}/catalog"), "wh", None, &creds)
        .await
        .unwrap();

    let message = list_lakekeeper_tables(&session, &["ns".into()], &creds, NonZeroUsize::MIN)
        .await
        .expect_err("a catalog without the generic-table API fails the listing")
        .to_string();

    assert!(
        message.contains(&format!(
            "{uri}/lakekeeper/v1/{WAREHOUSE_ID}/namespaces/ns/generic-tables"
        )),
        "{message}"
    );
    assert!(message.contains("generic-table API"), "{message}");
    assert!(message.contains("404"), "{message}");
    assert!(!message.contains("tok-secret"), "{message}");
}

/// Scenario: A catalog without the generic-table API fails the request
#[tokio::test]
async fn generic_listing_needs_a_prefix() {
    let (uri, requests) = crate::test_support::spawn_server("application/json", |request| {
        if request.starts_with("GET /catalog/v1/config") {
            (200, r#"{"defaults":{}}"#.into())
        } else if request.contains("parent=") {
            (200, r#"{"namespaces":[]}"#.into())
        } else {
            (200, r#"{"identifiers":[]}"#.into())
        }
    })
    .await;
    let creds = crate::test_support::base_creds();
    let session = CatalogSession::resolve(&format!("{uri}/catalog"), "wh", None, &creds)
        .await
        .unwrap();

    let message = list_lakekeeper_tables(&session, &["ns".into()], &creds, NonZeroUsize::MIN)
        .await
        .expect_err("a catalog with no warehouse prefix fails the listing")
        .to_string();

    assert!(message.contains("names no warehouse prefix"), "{message}");
    assert!(
        !requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request.contains("/lakekeeper/v1/")),
        "no generic-table request is sent without a prefix"
    );
}

/// Scenario: A generic table is read only with the credential Lakekeeper vends for it
#[tokio::test]
async fn a_generic_table_load_asks_for_vended_credentials_and_reads_them_for_its_location() {
    let (session, creds, requests) = generic_catalog(|_| {
        (
            200,
            r#"{"table":{"name":"delta_t","format":"delta","base-location":"s3://bucket/ns/delta_t","doc":"sales"},
                "config":{},
                "storage-credentials":[{"prefix":"s3://bucket/ns/delta_t","config":{
                    "s3.access-key-id":"AK","s3.secret-access-key":"VENDED-SECRET","s3.session-token":"ST"}}]}"#
                .into(),
        )
    })
    .await;

    let GenericTableLoad::Loaded(table) =
        load_generic_table(&session, &ident(&["ns"], "delta_t"), &creds)
            .await
            .expect("the load succeeds")
    else {
        panic!("expected a loaded table");
    };

    assert_eq!(table.format, "delta");
    assert_eq!(table.base_location, "s3://bucket/ns/delta_t");
    assert_eq!(table.doc.as_deref(), Some("sales"));
    assert!(!format!("{table:?}").contains("VENDED-SECRET"));
    let backend = table
        .vended_storage(true, &StaticStoreAddress::from(&creds))
        .expect("the covering credential becomes the storage");
    assert!(backend.secret_values().contains(&"VENDED-SECRET"));
    let load = requests
        .lock()
        .unwrap()
        .iter()
        .find(|r| r.contains("/generic-tables/delta_t"))
        .cloned()
        .unwrap();
    assert!(
        load.starts_with(&format!(
            "GET /lakekeeper/v1/{WAREHOUSE_ID}/namespaces/ns/generic-tables/delta_t "
        )),
        "{load}"
    );
    assert!(
        load.to_ascii_lowercase()
            .contains("x-iceberg-access-delegation: vended-credentials"),
        "{load}"
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_generic_table_answered_404_is_not_found() {
    let (session, creds, _) = generic_catalog(|_| (404, r#"{"error":{"code":404}}"#.into())).await;

    let load = load_generic_table(&session, &ident(&["ns"], "gone"), &creds)
        .await
        .unwrap();

    assert!(matches!(load, GenericTableLoad::NotFound));
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_generic_table_answered_403_is_denied_naming_the_table() {
    let (session, creds, _) =
        generic_catalog(|_| (403, r#"{"error":{"code":403,"type":"Forbidden"}}"#.into())).await;

    let load = load_generic_table(&session, &ident(&["ns"], "locked"), &creds)
        .await
        .unwrap();

    let GenericTableLoad::Denied(message) = load else {
        panic!("a 403 is a refusal of this table: {load:?}");
    };
    assert!(
        message.contains("ns.locked") && message.contains("403") && !message.contains("tok"),
        "{message}"
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_generic_table_load_answered_500_fails_naming_the_table() {
    let (session, creds, _) = generic_catalog(|_| (500, "boom".into())).await;

    let message = load_generic_table(&session, &ident(&["ns"], "broken"), &creds)
        .await
        .expect_err("a 500 fails the load")
        .to_string();

    assert!(
        message.contains("ns.broken") && message.contains("500"),
        "{message}"
    );
}
