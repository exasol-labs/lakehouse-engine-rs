use super::*;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};

const WAREHOUSE_ID: &str = "5c25f9c4-be40-11f1-a87d-17102559a460";
const PRINCIPAL: &str = "oidc~lakehouse-reader-a@corp.net";

fn recorded(text: &str) -> Value {
    let text = text
        .replace("<warehouse-id>", WAREHOUSE_ID)
        .replace("<principal:lakehouse-reader-a>", PRINCIPAL);
    serde_json::from_str(&text).expect("a fixture is one JSON object")
}

/// Scenario: One batch-check per pushdown decides every table that no earlier pushdown of the statement checked
#[test]
fn a_generic_table_is_checked_as_a_generic_table_operation_beside_an_iceberg_table() {
    let delta = TableIdentifier {
        generic: true,
        ..TableIdentifier::iceberg("ns.delta_t")
    };
    let tables = [&delta, &TableIdentifier::iceberg("ns.ice")];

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

    let request = build_batch_check(
        PRINCIPAL,
        &[&TableIdentifier::iceberg("authz.authz_alpha")],
        WAREHOUSE_ID,
    )
    .unwrap();

    assert_eq!(serde_json::to_value(request).unwrap(), fixture["request"]);
}

#[test]
fn each_table_gets_its_own_check_id_and_a_nested_namespace_is_split() {
    let request = build_batch_check(
        PRINCIPAL,
        &[
            &TableIdentifier::iceberg("a.b.t"),
            &TableIdentifier::iceberg("c.u"),
        ],
        WAREHOUSE_ID,
    )
    .unwrap();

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
    assert!(
        build_batch_check(
            PRINCIPAL,
            &[&TableIdentifier::iceberg("bare")],
            WAREHOUSE_ID
        )
        .is_err()
    );
}

#[test]
fn repeated_tables_are_checked_once_in_first_seen_order() {
    let (a, b) = (
        &TableIdentifier::iceberg("a.t"),
        &TableIdentifier::iceberg("b.u"),
    );
    assert_eq!(distinct_in_first_seen_order(&[a, b, a]), [a, b]);
}

/// What `body` answers to the read checks of `tables`.
fn answers(tables: &[&str], body: &str) -> Option<Vec<bool>> {
    let tables: Vec<_> = tables
        .iter()
        .copied()
        .map(TableIdentifier::iceberg)
        .collect();
    let request =
        build_batch_check(PRINCIPAL, &tables.iter().collect::<Vec<_>>(), WAREHOUSE_ID).unwrap();
    read_answers(&request.checks, body)
}

#[test]
fn each_catalog_write_is_checked_as_the_action_on_the_object_that_lakekeeper_guards() {
    let table = TableIdent::from_strs(["a", "b", "t"]).unwrap();
    let cases = [
        (
            CatalogWrite::Append(&table),
            json!({"table": {
                "warehouse-id": WAREHOUSE_ID,
                "namespace": ["a", "b"],
                "table": "t",
                "action": {"action": "commit"}
            }}),
        ),
        (
            CatalogWrite::CreateTable(&table),
            json!({"namespace": {
                "warehouse-id": WAREHOUSE_ID,
                "namespace": ["a", "b"],
                "action": {"action": "create_table"}
            }}),
        ),
        (
            CatalogWrite::CreateNamespace(&table.namespace),
            json!({"warehouse": {
                "warehouse-id": WAREHOUSE_ID,
                "action": {"action": "create_namespace"}
            }}),
        ),
    ];

    for (write, operation) in cases {
        let request = build_write_check(PRINCIPAL, write, WAREHOUSE_ID);

        assert_eq!(
            serde_json::to_value(request).unwrap(),
            json!({
                "checks": [{
                    "id": "write",
                    "identity": {"user": PRINCIPAL},
                    "operation": operation
                }],
                "error-on-not-found": false
            })
        );
    }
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

        assert_eq!(answers(&["authz.authz_alpha"], &body).unwrap(), [allowed]);
    }
}

#[test]
fn an_answer_is_read_only_when_it_holds_one_boolean_per_check() {
    let tables = ["a.t", "b.u"];
    let good = json!({"results": [
        {"id": "read-data", "allowed": true},
        {"id": "read-data-1", "allowed": false}
    ]});
    assert_eq!(answers(&tables, &good.to_string()).unwrap(), [true, false]);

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
        assert!(answers(&tables, &body.to_string()).is_none(), "{body}");
    }
}

#[test]
fn a_cannot_inspect_refusal_names_the_missing_privilege() {
    let fixture = recorded(include_str!(
        "../tests/fixtures/lakekeeper/batch-check/cannot-inspect.json"
    ));
    let body = fixture["response"]["body"].to_string();

    let UdfError::User(message) = refusal("http://lk/management", 403, &body, READ_NEEDS_GRANT)
    else {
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
    let checked: Vec<_> = tables
        .iter()
        .copied()
        .map(TableIdentifier::iceberg)
        .collect();
    lakekeeper_batch_check(
        &session,
        PRINCIPAL,
        &checked.iter().collect::<Vec<_>>(),
        &creds,
    )
    .await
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

    let decisions = lakekeeper_batch_check(
        &session,
        PRINCIPAL,
        &tables.map(TableIdentifier::iceberg).each_ref(),
        &creds,
    )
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
