use super::*;
use lakehouse_catalog::exported_test_support::spawn_server;

const PREFIX: &str = "wh-id";
const VENDED_SECRET: &str = "VENDED-SECRET-VALUE";

/// A Lakekeeper stand-in whose namespace `ns` holds no Iceberg table and the generic tables
/// `generic`, each answered by `load` when loaded.
async fn lakekeeper(
    generic: &'static str,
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
            (200, format!(r#"{{"identifiers":{generic}}}"#))
        } else if path.contains("/generic-tables/") {
            load(path)
        } else {
            (500, format!("unexpected {path}"))
        }
    })
    .await
}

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
        true,
        DirectoryOptions {
            merge_mode: crate::adapter::parquet_directory::MergeMode::FoldEveryFile,
            hive_partitioning: true,
        },
        concurrency,
    )
}

async fn listed(client: &LakekeeperCatalogClient) -> Result<CatalogListing, UdfError> {
    let idents = client.list_table_idents(&["ns".into()]).await?;
    client.load_listed_tables(&idents).await
}

fn reasons(listing: &CatalogListing) -> Vec<(String, String)> {
    listing
        .skipped
        .iter()
        .map(|entry| {
            let SkipReason::GenericTable { detail } = &entry.reason else {
                panic!("expected a generic-table skip: {entry:?}");
            };
            (entry.ident.name.clone(), detail.clone())
        })
        .collect()
}

const MIXED: &str = r#"[
    {"namespace":["ns"],"name":"lance_t","format":"lance"},
    {"namespace":["ns"],"name":"gone","format":"delta"},
    {"namespace":["ns"],"name":"no_format","format":null}
]"#;

/// Scenario: A generic table the adapter cannot read is skipped with its reason
#[tokio::test]
async fn unreadable_formats_are_skipped_without_a_load() {
    let (uri, requests) = lakekeeper(MIXED, |_| (404, r#"{"error":{}}"#.into())).await;

    let listing = listed(&client(&uri, true))
        .await
        .expect("skips fail nothing");

    assert!(listing.tables.is_empty());
    assert_eq!(
        reasons(&listing),
        [
            (
                "lance_t".into(),
                "generic table format 'lance' is not readable; readable formats are delta and parquet"
                    .into()
            ),
            (
                "gone".into(),
                "catalog reported it is not a loadable generic table".into()
            ),
            (
                "no_format".into(),
                "generic table reports no format; readable formats are delta and parquet".into()
            ),
        ]
    );
    let loads: Vec<String> = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.contains("/generic-tables/"))
        .map(|r| r.lines().next().unwrap().to_string())
        .collect();
    assert_eq!(loads.len(), 1, "only the delta table is loaded: {loads:?}");
    assert!(loads[0].contains("/lakekeeper/v1/wh-id/namespaces/ns/generic-tables/gone"));
}

/// Scenario: A generic table the adapter cannot read is skipped with its reason
#[tokio::test]
async fn without_vending_every_generic_table_is_skipped_unloaded() {
    let (uri, requests) = lakekeeper(MIXED, |_| (500, "never asked".into())).await;

    let listing = listed(&client(&uri, false))
        .await
        .expect("skips fail nothing");

    assert!(reasons(&listing).iter().all(
        |(_, reason)| reason == "generic tables need use_vended_credentials in the CONNECTION"
    ));
    assert_eq!(listing.skipped.len(), 3);
    assert!(
        !requests
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.contains("/generic-tables/")),
        "no generic table is loaded without vending"
    );
}

/// Scenario: A generic table that disappears is skipped and any other failure to read it fails the request
#[tokio::test]
async fn a_load_answered_500_fails_the_listing_naming_the_table() {
    let (uri, _) = lakekeeper(
        r#"[{"namespace":["ns"],"name":"broken","format":"Delta"}]"#,
        |_| (500, "boom".into()),
    )
    .await;

    let message = listed(&client(&uri, true))
        .await
        .expect_err("a 500 is a catalog fault")
        .to_string();

    assert!(
        message.contains("ns.broken") && message.contains("500"),
        "{message}"
    );
}

/// Scenario: A generic table is read only with the credential Lakekeeper vends for it
#[tokio::test]
async fn a_storage_read_that_fails_names_the_table_and_location_without_the_credential() {
    let (uri, _) = lakekeeper(
        r#"[{"namespace":["ns"],"name":"sales","format":"DELTA"}]"#,
        |_| {
            (
                200,
                format!(
                    r#"{{"table":{{"name":"sales","format":"delta","base-location":"s3://bucket/sales"}},
                        "config":{{}},
                        "storage-credentials":[{{"prefix":"s3://bucket/sales","config":{{
                            "s3.access-key-id":"AK","s3.secret-access-key":"{VENDED_SECRET}",
                            "s3.endpoint":"http://127.0.0.1:1","s3.region":"us-east-1",
                            "s3.path-style-access":"true"}}}}]}}"#
                ),
            )
        },
    )
    .await;

    let message = listed(&client(&uri, true))
        .await
        .expect_err("a log the vended credential cannot read fails CREATE")
        .to_string();

    assert!(message.contains("ns.sales"), "{message}");
    assert!(message.contains("s3://bucket/sales"), "{message}");
    assert!(!message.contains(VENDED_SECRET), "{message}");
}

/// Scenario: A generic table is read only with the credential Lakekeeper vends for it
#[tokio::test]
async fn a_load_that_vends_no_covering_credential_fails_and_never_uses_static_keys() {
    let (uri, _) = lakekeeper(
        r#"[{"namespace":["ns"],"name":"sales","format":"parquet"}]"#,
        |_| {
            (
                200,
                r#"{"table":{"name":"sales","format":"parquet","base-location":"s3://bucket/sales"},
                    "config":{},
                    "storage-credentials":[{"prefix":"s3://other/","config":{
                        "s3.access-key-id":"AK","s3.secret-access-key":"S"}}]}"#
                    .into(),
            )
        },
    )
    .await;

    let message = listed(&client(&uri, true))
        .await
        .expect_err("no covering credential, no read")
        .to_string();

    assert!(
        message.contains("ns.sales") && message.contains("s3://bucket/sales"),
        "{message}"
    );
}
