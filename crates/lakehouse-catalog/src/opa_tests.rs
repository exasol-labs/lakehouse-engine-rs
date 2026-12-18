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
fn an_opa_uri_is_an_absolute_http_url_without_user_information() {
    for field in ["opa_policy_uri", "opa_row_filters_uri"] {
        for uri in [
            "http://opa:8181/v1/data/trino/allow",
            "HTTPS://opa.internal/v1/data/trino/allow",
        ] {
            check_opa_uri(field, uri).unwrap_or_else(|error| panic!("{uri}: {error}"));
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
            let message = check_opa_uri(field, uri).unwrap_err().to_string();
            assert!(message.contains(&format!("'{field}'")), "{uri}: {message}");
            let example = match field {
                "opa_row_filters_uri" => "/v1/data/trino/rowFilters",
                _ => "/v1/data/trino/allow",
            };
            assert!(message.ends_with(example), "{uri}: {message}");
            assert!(!message.contains("hunter2"), "{uri}: {message}");
        }
    }
}

#[test]
fn the_row_filter_input_equals_the_one_trino_sends() {
    let check = check("http://opa/v1/data/trino/allow");

    assert_eq!(
        get_row_filters(&check, "Sales.EU.Orders").unwrap(),
        json!({"input": {
            "context": {"identity": {"user": "alice@corp.net", "groups": []}},
            "action": {
                "operation": "GetRowFilters",
                "resource": {"table": {
                    "catalogName": "Lake_Prod",
                    "schemaName": "sales.eu",
                    "tableName": "orders",
                }},
            },
        }})
    );
}

#[test]
fn a_row_filter_answer_reads_as_its_elements_and_an_absent_list_as_none() {
    let filter = |expression: &str, identity: Option<&str>| OpaRowFilter {
        expression: expression.into(),
        identity: identity.map(str::to_string),
    };
    for (body, expected) in [
        ("{}", vec![]),
        (r#"{"result":null}"#, vec![]),
        (r#"{"result":[]}"#, vec![]),
        (
            r#"{"result":[{"expression":"region = 'EU'"},{"expression":"id > 1","identity":null}]}"#,
            vec![filter("region = 'EU'", None), filter("id > 1", None)],
        ),
        (
            r#"{"result":[{"expression":"id > 1","identity":"bob"}]}"#,
            vec![filter("id > 1", Some("bob"))],
        ),
    ] {
        assert_eq!(read_row_filters(body), Ok(expected), "{body}");
    }
    for (body, defect) in [
        ("[]", "not a JSON object"),
        ("<html>", "not a JSON object"),
        (r#"{"result":true}"#, "neither an array nor null"),
        (
            r#"{"result":{"expression":"x"}}"#,
            "neither an array nor null",
        ),
        (r#"{"result":["region = 'EU'"]}"#, "not an object"),
        (r#"{"result":[{"identity":"bob"}]}"#, "no string expression"),
        (r#"{"result":[{"expression":1}]}"#, "no string expression"),
        (
            r#"{"result":[{"expression":"x","identity":7}]}"#,
            "an identity that is neither a string nor null",
        ),
    ] {
        let found = read_row_filters(body).unwrap_err();
        assert!(found.contains(defect), "{body}: {found}");
    }
}

/// A catalog session, its CONNECTION, and the base URI of a fake server that gives OPA's
/// `answer` after the catalog's config.
async fn opa_at(
    answer: impl Fn(&str) -> (u16, String) + Send + 'static,
) -> (CatalogSession, ConnectionCreds, String) {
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
    let session = CatalogSession::resolve(&format!("{uri}/catalog"), "wh", None, &creds)
        .await
        .expect("the fake catalog's config resolves");
    (session, creds, uri)
}

/// Asks about [`orders`] at a fake OPA that gives `answer`.
async fn ask_against(
    answer: impl Fn(&str) -> (u16, String) + Send + 'static,
) -> Result<OpaReadDecisions, UdfError> {
    let (session, creds, uri) = opa_at(answer).await;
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

/// Scenario: A row-filter answer the adapter cannot read refuses the query
#[tokio::test]
async fn a_row_filter_answer_the_adapter_cannot_read_names_the_address_and_hides_the_token() {
    for (status, body, named) in [
        (401, format!("echo {TOKEN}"), "HTTP 401"),
        (500, format!("echo {TOKEN}"), "HTTP 500"),
        (
            200,
            format!(r#"{{"result":"x","echo":"{TOKEN}"}}"#),
            "HTTP 200 with a result that is neither an array nor null",
        ),
    ] {
        let (session, creds, uri) = opa_at(move |_| (status, body.clone())).await;
        let row_filters_uri = format!("{uri}/v1/data/trino/rowFilters");
        let message = opa_row_filters(
            &session,
            &row_filters_uri,
            &check("unused"),
            "Sales.EU.Orders",
            &creds,
        )
        .await
        .unwrap_err()
        .to_string();

        for part in [
            named,
            "opa_row_filters_uri",
            "/v1/data/trino/rowFilters",
            "echo",
        ] {
            assert!(message.contains(part), "needs {part}: {message}");
        }
        assert!(!message.contains(TOKEN), "{message}");
    }
}
