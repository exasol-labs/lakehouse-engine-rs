use super::*;
use crate::adapter::pushdown::test_support::{
    UNREACHABLE_CATALOG, sample_storage, vendored_delta_store,
};
use crate::adapter::tests::parquet_fixture::{in_memory_store, nullable, parquet_bytes};
use arrow::datatypes::DataType;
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

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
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

/// A load answer for `sales` at `base_location` that vends a credential for `prefix` only.
fn sales_load(base_location: &str, prefix: &str) -> String {
    format!(
        r#"{{"table":{{"name":"sales","format":"parquet","base-location":"{base_location}"}},
            "config":{{}},
            "storage-credentials":[{{"prefix":"{prefix}","config":{{
                "s3.access-key-id":"AK","s3.secret-access-key":"{VENDED_SECRET}"}}}}]}}"#
    )
}

const SALES: &str = r#"[{"namespace":["ns"],"name":"sales","format":"parquet"}]"#;

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_load_that_vends_no_covering_credential_is_skipped_and_never_uses_static_keys() {
    let (uri, _) = lakekeeper(SALES, |_| {
        (200, sales_load("s3://bucket/sales", "s3://other/"))
    })
    .await;

    let listing = listed(&client(&uri, true))
        .await
        .expect("a table without a usable credential is skipped");

    assert!(listing.tables.is_empty());
    let reasons = reasons(&listing);
    assert_eq!(reasons.len(), 1);
    assert!(
        reasons[0].1.contains("s3://bucket/sales") && !reasons[0].1.contains(VENDED_SECRET),
        "{reasons:?}"
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn an_empty_base_location_is_skipped() {
    let (uri, _) = lakekeeper(SALES, |_| (200, sales_load(" ", "s3://bucket/"))).await;

    let listing = listed(&client(&uri, true)).await.expect("skipped");

    assert_eq!(
        reasons(&listing),
        [("sales".into(), "its base-location is empty".into())]
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_load_the_catalog_refuses_with_403_is_skipped() {
    let (uri, _) = lakekeeper(SALES, |_| {
        (403, r#"{"error":{"code":403,"type":"Forbidden"}}"#.into())
    })
    .await;

    let listing = listed(&client(&uri, true)).await.expect("skipped");

    let reasons = reasons(&listing);
    assert_eq!(reasons.len(), 1);
    assert!(
        reasons[0].1.contains("ns.sales") && reasons[0].1.contains("403"),
        "{reasons:?}"
    );
}

fn sales_ident() -> CatalogTableIdent {
    CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: "sales".into(),
    }
}

fn storage_at(table_root: &str) -> GenericStorage {
    GenericStorage {
        table_root: table_root.into(),
        backend: sample_storage(),
    }
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[tokio::test]
async fn a_delta_generic_table_is_declared_from_its_log_with_its_doc() {
    let admission = client(UNREACHABLE_CATALOG, true)
        .declare_files(
            GenericFormat::Delta,
            sales_ident(),
            Some("daily sales".into()),
            &storage_at("s3://bucket/t/"),
            vendored_delta_store("basic_partitioned").await,
        )
        .await
        .expect("the vendored log declares");

    let TableAdmission::Admitted(table) = admission else {
        panic!("a readable log is admitted");
    };
    assert_eq!(table.format, lakehouse_catalog::TableFormat::Delta);
    assert_eq!(table.comment.as_deref(), Some("daily sales"));
    assert!(!table.columns.is_empty());
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[tokio::test]
async fn a_parquet_generic_table_is_declared_from_its_footers_with_its_doc() {
    let data = parquet_bytes(vec![nullable("id", DataType::Int64)], 1);
    let store = in_memory_store(&[("t/region=eu/part-0.parquet", &data)]).await;

    let admission = client(UNREACHABLE_CATALOG, true)
        .declare_files(
            GenericFormat::Parquet,
            sales_ident(),
            Some("daily sales".into()),
            &storage_at("s3://bucket/t"),
            store,
        )
        .await
        .expect("the footer declares");

    let TableAdmission::Admitted(table) = admission else {
        panic!("a directory with a data file is admitted");
    };
    assert_eq!(table.comment.as_deref(), Some("daily sales"));
    let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "region"]);
}

/// Scenario: A generic table the adapter cannot read is skipped with its reason
#[tokio::test]
async fn a_parquet_generic_table_without_a_data_file_is_skipped() {
    let admission = client(UNREACHABLE_CATALOG, true)
        .declare_files(
            GenericFormat::Parquet,
            sales_ident(),
            None,
            &storage_at("s3://bucket/t"),
            in_memory_store(&[]).await,
        )
        .await
        .expect("an empty directory is no failure");

    let TableAdmission::Skipped(skipped) = admission else {
        panic!("an empty directory is skipped");
    };
    assert_eq!(skipped.reason, SkipReason::NoDataFile);
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[test]
fn the_client_reports_the_iceberg_session_prefix() {
    let client = client(UNREACHABLE_CATALOG, true);
    assert_eq!(client.catalog_prefix(), client.iceberg().catalog_prefix());
}

/// Scenario: Planning keeps at most METADATA_READ_CONCURRENCY metadata reads in flight
#[tokio::test]
async fn delta_file_phases_run_together_and_a_parquet_one_holds_the_whole_budget() {
    let budget = ReadBudget::new(NonZeroUsize::new(3).unwrap());

    let deltas = [
        budget.file_phase(GenericFormat::Delta).await.unwrap(),
        budget.file_phase(GenericFormat::Delta).await.unwrap(),
    ];
    let load = budget.one_read().await.unwrap();
    assert!(
        budget.permits.try_acquire().is_err(),
        "two Delta tables and a load use a budget of three"
    );
    drop((deltas, load));

    let parquet = budget.file_phase(GenericFormat::Parquet).await.unwrap();
    assert!(
        budget.permits.try_acquire().is_err(),
        "nothing runs beside a Parquet file phase"
    );
    drop(parquet);
    assert!(budget.permits.try_acquire_many(3).is_ok());
}
