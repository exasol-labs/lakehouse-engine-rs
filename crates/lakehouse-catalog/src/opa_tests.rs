use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

const TOKEN: &str = "tok-5f1c";

fn check(policy_uri: &str) -> OpaReadCheck<'_> {
    OpaReadCheck {
        policy_uri,
        trino_catalog: "Lake_Prod",
        trino_user: "alice@corp.net",
    }
}

fn orders() -> OpaTable<'static> {
    OpaTable {
        table: "Sales.EU.Orders",
        columns: vec!["Id".into(), "Secret".into()],
    }
}

#[test]
fn the_input_equals_the_one_trino_sends_for_reading_a_table() {
    let check = check("http://opa/v1/data/trino/allow");
    let context = json!({"identity": {"user": "alice@corp.net", "groups": []}});

    assert_eq!(
        access_catalog(&check),
        json!({"input": {
            "context": context,
            "action": {
                "operation": "AccessCatalog",
                "resource": {"catalog": {"name": "Lake_Prod"}},
            },
        }})
    );
    assert_eq!(
        select_from_columns(&check, &orders()).unwrap(),
        json!({"input": {
            "context": context,
            "action": {
                "operation": "SelectFromColumns",
                "resource": {"table": {
                    "catalogName": "Lake_Prod",
                    "schemaName": "sales.eu",
                    "tableName": "orders",
                    "columns": ["id", "secret"],
                }},
            },
        }})
    );
}

#[test]
fn only_a_boolean_result_is_a_decision() {
    assert_eq!(read_decision(r#"{"result":true}"#), Ok(true));
    assert_eq!(read_decision(r#"{"result":false}"#), Ok(false));
    for (body, defect) in [
        ("{}", "names no decision"),
        (r#"{"result":{"allow":true}}"#, "not a JSON boolean"),
        (r#"{"result":"true"}"#, "not a JSON boolean"),
        (r#"{"result":null}"#, "not a JSON boolean"),
        ("true", "not a JSON object"),
        ("<html>", "not a JSON object"),
    ] {
        let found = read_decision(body).unwrap_err();
        assert!(found.contains(defect), "{body}: {found}");
    }
}

#[test]
fn a_policy_uri_is_an_absolute_http_url_without_user_information() {
    for uri in [
        "http://opa:8181/v1/data/trino/allow",
        "HTTPS://opa.internal/v1/data/trino/allow",
    ] {
        check_opa_policy_uri(uri).unwrap_or_else(|error| panic!("{uri}: {error}"));
    }
    for uri in [
        "opa:8181/v1/data/trino/allow",
        "/v1/data/trino/allow",
        "ftp://opa/allow",
        "http://",
        "http://svc:hunter2@opa/allow",
        "http://svc@opa/allow",
        "svc:hunter2@opa/allow",
    ] {
        let message = check_opa_policy_uri(uri).unwrap_err().to_string();
        assert!(message.contains("'opa_policy_uri'"), "{uri}: {message}");
        assert!(!message.contains("hunter2"), "{uri}: {message}");
    }
}

/// Asks about [`orders`] at a fake server that gives OPA's `answer` after the catalog's config.
async fn ask_against(
    answer: impl Fn(&str) -> (u16, String) + Send + 'static,
) -> Result<OpaReadDecisions, UdfError> {
    let (uri, _) = crate::test_support::spawn_server("application/json", move |request| {
        if request.starts_with("GET /catalog/v1/config") {
            (200, "{}".into())
        } else {
            answer(request)
        }
    })
    .await;
    let creds = ConnectionCreds {
        token: Some(TOKEN.into()),
        ..crate::test_support::base_creds()
    };
    let session = CatalogSession::resolve(&format!("{uri}/catalog"), "wh", None, &creds).await?;
    let policy_uri = format!("{uri}/v1/data/trino/allow");
    opa_read_decisions(&session, &check(&policy_uri), &[orders()], &creds).await
}

/// Scenario: An OPA request without a boolean decision refuses the query
#[tokio::test]
async fn an_answer_that_is_not_a_boolean_decision_is_never_an_allow() {
    for (status, body, named) in [
        (401, format!("echo {TOKEN}"), "HTTP 401"),
        (500, format!("echo {TOKEN}"), "HTTP 500"),
        (
            200,
            format!(r#"{{"result":"true","echo":"{TOKEN}"}}"#),
            "HTTP 200",
        ),
    ] {
        let message = ask_against(move |_| (status, body.clone()))
            .await
            .unwrap_err()
            .to_string();

        for part in [named, "opa_policy_uri", "/v1/data/trino/allow", "echo"] {
            assert!(message.contains(part), "needs {part}: {message}");
        }
        assert!(!message.contains(TOKEN), "{message}");
    }
}

/// Scenario: Every catalog request kind is bounded and retried
#[tokio::test]
async fn an_opa_request_answered_503_once_succeeds_at_the_second_attempt() {
    let attempts = AtomicUsize::new(0);

    let decisions = ask_against(move |_| match attempts.fetch_add(1, Ordering::SeqCst) {
        0 => (503, "busy".into()),
        _ => (200, r#"{"result":true}"#.into()),
    })
    .await
    .expect("a 503 is retried to success");

    assert!(decisions.catalog_allowed && decisions.tables[0].allowed);
}
