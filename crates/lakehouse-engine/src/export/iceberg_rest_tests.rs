use super::*;
use crate::export::check::ExportCheck;
use crate::export::target;
use crate::export::test_support::{CONNECTION, static_key_connection};
use crate::permission::{MappedUser, PolicySource};
use lakehouse_catalog::exported_test_support::spawn_server;

fn connection() -> ExportConnection {
    static_key_connection("https://catalog.example", false)
}

#[test]
fn a_table_name_without_a_namespace_is_refused_naming_it() {
    let refused = target::of(connection(), "orders").err().expect("a refusal");

    assert!(
        refused.to_string().contains("TABLE_NAME = 'orders'"),
        "{refused}"
    );
}

#[test]
fn a_table_name_with_a_namespace_of_several_levels_opens_a_target() {
    assert!(target::of(connection(), "sales.eu.orders").is_ok());
}

#[test]
fn an_unwritable_connection_is_refused_naming_the_connection_and_the_field() {
    let creds = connection().creds;
    let secret = creds.secret_key.clone();
    let cases = [
        (
            "no warehouse",
            ConnectionCreds {
                token: Some("t".into()),
                ..Default::default()
            },
            vec!["CONNECTION 'LAKEHOUSE_CATALOG_CREDS'", "warehouse"],
        ),
        (
            "SigV4 signing",
            ConnectionCreds {
                use_sigv4: true,
                ..creds
            },
            vec!["CONNECTION 'LAKEHOUSE_CATALOG_CREDS'", "use_sigv4", "SigV4"],
        ),
    ];

    for (case, creds, fragments) in cases {
        let message = refuse_unwritable(CONNECTION, &creds)
            .expect_err(case)
            .to_string();
        assert!(
            message.starts_with("LAKEHOUSE_EXPORT: "),
            "{case}: {message}"
        );
        for fragment in fragments {
            assert!(
                message.contains(fragment),
                "{case}: {message} lacks {fragment}"
            );
        }
        assert!(!message.contains(&secret), "{case}: {message}");
    }
}

#[test]
fn an_unappendable_table_is_refused_naming_it_and_the_rule() {
    let table = TableIdent::from_strs(["ns", "t"]).unwrap();
    let cases = [
        (
            Refusal::FormatVersion(3),
            "table ns.t has format version 3; the export appends only to tables of format \
             version 1 or 2",
        ),
        (
            Refusal::FieldsNamedLikeColumns(vec!["c0 (void)".into()]),
            "table ns.t keeps the dropped partition field c0 (void) under the name of a column; \
             the export appends only to tables whose partition fields are not named like a column",
        ),
    ];

    for (refused, text) in cases {
        assert_eq!(
            unappendable(&table, refused).to_string(),
            format!("LAKEHOUSE_EXPORT: {text}")
        );
    }
}

/// Scenario: A failed check refuses the export and names the cause
#[tokio::test]
async fn an_export_without_a_readable_lakekeeper_answer_creates_nothing() {
    for (status, body, cause) in [
        (200, r#"{"results":[]}"#, "batch-check"),
        (400, r#"{"error":{"type":"Broken"}}"#, "HTTP 400"),
    ] {
        let (uri, requests) = spawn_server("application/json", move |request| {
            if request.starts_with("GET /catalog/v1/config") {
                (200, r#"{"defaults":{"prefix":"p"}}"#.into())
            } else if request.starts_with("POST /management/v1/action/batch-check ") {
                (status, body.into())
            } else {
                (404, "{}".into())
            }
        })
        .await;
        let mapped = MappedUser {
            user: "EXPORTER".into(),
            principal: "oidc~exporter".into(),
            policy: PolicySource::Lakekeeper,
        };
        let connection = ExportConnection {
            check: Some(ExportCheck(mapped)),
            ..static_key_connection(&format!("{uri}/catalog"), true)
        };
        let target = target::of(connection, "a.b.t").expect("a target");

        let refused = target.prepare().await.expect_err(cause).to_string();

        assert!(refused.contains(cause), "{refused}");
        let requests = requests.lock().unwrap();
        let sent: Vec<&str> = requests
            .iter()
            .filter(|request| request.starts_with("POST "))
            .filter_map(|request| request.lines().next())
            .collect();
        assert_eq!(sent, ["POST /management/v1/action/batch-check HTTP/1.1"]);
        assert!(
            requests
                .iter()
                .any(|request| request.contains("create_namespace")),
            "{requests:?}"
        );
    }
}
