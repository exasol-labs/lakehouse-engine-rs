use super::*;
use crate::adapter::pushdown::test_support::sample_storage;
use lakehouse_catalog::exported_test_support::spawn_server;

const PREFIX: &str = "wh-id";
const VENDED_SECRET: &str = "VENDED-SECRET-VALUE";

/// A Lakekeeper stand-in whose namespace `ns` holds generic tables over two listing pages, each
/// answered by `load`.
async fn lakekeeper(
    load: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
    spawn_server("application/json", move |request| {
        let path = request.split(' ').nth(1).unwrap_or_default();
        if path.starts_with("/catalog/v1/config") {
            (200, format!(r#"{{"defaults":{{"prefix":"{PREFIX}"}}}}"#))
        } else if path.contains("/namespaces?parent=") {
            (200, r#"{"namespaces":[]}"#.into())
        } else if path.ends_with("/namespaces/ns/tables") {
            (200, r#"{"identifiers":[]}"#.into())
        } else if path.ends_with("/namespaces/ns/generic-tables") {
            (200, FIRST_PAGE.into())
        } else if path.contains("/generic-tables?pageToken=p2") {
            (200, SECOND_PAGE.into())
        } else {
            load(path)
        }
    })
    .await
}

const FIRST_PAGE: &str = r#"{"next-page-token":"p2","identifiers":[
    {"namespace":["ns"],"name":"uncovered","format":"Delta"},
    {"namespace":["ns"],"name":"nowhere","format":"delta"}]}"#;
const SECOND_PAGE: &str = r#"{"identifiers":[
    {"namespace":["ns"],"name":"absent","format":"delta"},
    {"namespace":["ns"],"name":"gone","format":"parquet"},
    {"namespace":["ns"],"name":"failing","format":"delta"},
    {"namespace":["ns"],"name":"unreadable","format":"delta"},
    {"namespace":["ns"],"name":"no_format","format":null}]}"#;

fn client(uri: &str, use_vended_credentials: bool) -> LakekeeperCatalogClient {
    let creds = ConnectionCreds {
        warehouse: "wh".into(),
        use_vended_credentials,
        ..Default::default()
    };
    let concurrency = NonZeroUsize::new(4).unwrap();
    LakekeeperCatalogClient::new(
        IcebergRestCatalogClient::new(
            format!("{uri}/catalog"),
            creds.clone(),
            true,
            None,
            concurrency,
        ),
        creds,
        sample_storage(),
        true,
        DirectoryOptions {
            merge_mode: crate::adapter::parquet_directory::MergeMode::FoldEveryFile,
            hive_partitioning: true,
        },
        concurrency,
    )
}

fn generic_ident(name: &str) -> CatalogTableIdent {
    CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: name.into(),
    }
}

fn sales_load(base_location: &str, prefix: &str) -> String {
    format!(
        r#"{{"table":{{"name":"sales","format":"delta","base-location":"{base_location}"}},
            "config":{{}},
            "storage-credentials":[{{"prefix":"{prefix}","config":{{
                "s3.access-key-id":"AK","s3.secret-access-key":"{VENDED_SECRET}",
                "s3.endpoint":"http://127.0.0.1:1","s3.region":"us-east-1",
                "s3.path-style-access":"true"}}}}]}}"#
    )
}

#[tokio::test]
async fn a_generic_table_that_fails_to_load_fails_the_listing_without_the_credential() {
    let (uri, _) = lakekeeper(|path| match path.rsplit('/').next() {
        Some("uncovered") => (200, sales_load("s3://bucket/sales", "s3://other/")),
        Some("nowhere") => (200, sales_load(" ", "s3://bucket/")),
        Some("absent") => (200, r#"{"table":{"format":"delta"}}"#.into()),
        Some("failing") => (500, "boom".into()),
        Some("unreadable") => (200, sales_load("s3://bucket/sales", "s3://bucket/")),
        _ => (404, r#"{"error":{}}"#.into()),
    })
    .await;
    let client = client(&uri, true);
    client.list_table_idents(&["ns".into()]).await.unwrap();

    for (name, cause) in [
        ("uncovered", "s3://bucket/sales"),
        ("nowhere", "its base-location is empty"),
        ("absent", "its base-location is empty"),
        (
            "gone",
            "catalog reported it is not a loadable generic table",
        ),
        ("failing", "500"),
        ("unreadable", "s3://bucket/sales"),
    ] {
        let message = client
            .load_listed_tables(&[generic_ident(name)])
            .await
            .expect_err(name)
            .to_string();
        assert!(message.contains(cause), "{name}: {message}");
        assert!(!message.contains(VENDED_SECRET), "{name}: {message}");
    }
}

#[tokio::test]
async fn a_generic_table_without_a_format_is_skipped_unloaded() {
    let (uri, _) = lakekeeper(|_| (500, "a load was sent".into())).await;
    let client = client(&uri, true);
    client.list_table_idents(&["ns".into()]).await.unwrap();

    let listing = client
        .load_listed_tables(&[generic_ident("no_format")])
        .await
        .expect("it is skipped");

    assert_eq!(
        listing.skipped,
        [SkippedTable {
            ident: generic_ident("no_format"),
            reason: SkipReason::GenericTable {
                detail: "generic table reports no format".into()
            },
        }]
    );
}

/// Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint
#[tokio::test]
async fn a_load_refused_with_403_is_no_stale_table() {
    let (uri, _) = lakekeeper(|_| (403, r#"{"error":{}}"#.into())).await;
    let opened = client(&uri, true)
        .open_generic(&generic_ident("sales"))
        .await
        .unwrap();
    assert!(matches!(opened.err(), Some(GenericTableFault::Refused(_))));
}

#[test]
fn an_unlisted_format_is_named_in_its_skip_reason() {
    for (format, expected) in [
        (None, "generic table reports no format"),
        (Some("  "), "generic table reports no format"),
        (
            Some(" ICEBERG "),
            "generic table format 'ICEBERG' is not readable as a generic table; register it as \
             an Iceberg table",
        ),
    ] {
        assert_eq!(unlisted_format(format), expected, "{format:?}");
    }
}
