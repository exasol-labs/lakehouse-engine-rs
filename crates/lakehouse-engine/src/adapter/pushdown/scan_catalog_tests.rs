use super::super::test_support::{
    UNREACHABLE_CATALOG, catalog_table, sample_storage, sigv4_creds, user_message,
};
use super::*;
use crate::adapter::direct_storage_properties::join_storage_path;
use crate::adapter::pushdown::test_support::connection_storage;
use lakehouse_catalog::CatalogTableIdent;

const UNITY_TABLE_NAME: &str = "cat.sch.orders";

fn unity_table(format: TableFormat) -> CatalogTable {
    CatalogTable {
        ident: CatalogTableIdent {
            namespace: vec!["cat".into(), "sch".into()],
            name: "orders".into(),
        },
        vended_credential_key: Some("table-id-1".into()),
        ..catalog_table(format, "s3://bucket/cat/sch/orders")
    }
}

/// Scenario: A Unity Catalog table whose pushdown lookup reports the Iceberg format is refused
#[tokio::test]
async fn a_unity_catalog_load_refuses_an_iceberg_table() {
    let creds = sigv4_creds();
    let session = UnityCatalogSession::new(UNREACHABLE_CATALOG, creds.clone());
    let table = unity_table(TableFormat::Iceberg);
    let storage = sample_storage();

    let err = open_unity_table(&session, &table, connection_storage(&storage, &creds))
        .await
        .err()
        .expect("a Unity Catalog table reporting the Iceberg format must be refused");

    let message = user_message(err);
    assert!(
        message.contains(UNITY_TABLE_NAME),
        "the refusal must name the table it refused: {message}"
    );
    assert!(
        message.contains("Iceberg"),
        "the refusal must name the format the catalog reported: {message}"
    );
}

#[test]
fn a_direct_storage_load_composes_the_table_root_that_enumeration_composes() {
    for (address, directory, expected) in [
        (
            "s3://warehouse/direct",
            "events",
            "s3://warehouse/direct/events",
        ),
        (
            "s3://warehouse/lake/direct",
            "event_labels",
            "s3://warehouse/lake/direct/event_labels",
        ),
        (
            "s3://warehouse/direct//",
            "events",
            "s3://warehouse/direct/events",
        ),
    ] {
        let root = ObjectLocation::from_raw(&join_storage_path(address, None))
            .expect("a CONNECTION address names a root");

        let table_root = direct_storage_table_root(&root, directory)
            .expect("a first-level directory composes a table root");

        assert_eq!(table_root.to_wire(), expected, "{address} + {directory}");
        assert_eq!(
            join_storage_path(address, Some(directory)),
            expected,
            "enumeration composes the same root for {address} + {directory}"
        );
    }
}

#[test]
fn a_recorded_identifier_recovers_its_namespace_segments_and_table_name() {
    let three_level = unity_table_ident("cat.sch.orders").expect("a three-level identifier");

    assert_eq!(
        three_level.namespace,
        vec!["cat".to_string(), "sch".to_string()]
    );
    assert_eq!(three_level.name, "orders");
}

#[test]
fn a_recorded_identifier_naming_no_unity_table_is_refused() {
    for (unresolvable, cause) in [
        ("orders", "catalog.schema.table"),
        ("cat.sch.", "last dot-separated segment is empty"),
        ("", "catalog.schema.table"),
        ("   ", "catalog.schema.table"),
    ] {
        let err = unity_table_ident(unresolvable)
            .expect_err("an identifier naming no table must be refused");
        assert!(
            err.to_string().contains(&format!("'{unresolvable}'")),
            "the refusal must name the identifier it could not resolve: {err}"
        );
        assert!(err.to_string().contains(cause), "{unresolvable:?}: {err}");
    }
}

#[test]
fn a_direct_storage_identifier_naming_no_first_level_directory_is_refused() {
    for unresolvable in ["", "   ", "sub/dir", "sub\\dir", "..", "."] {
        let err = direct_storage_directory(unresolvable)
            .expect_err("an identifier naming no first-level directory must be refused");
        assert!(
            err.to_string().contains(&format!("'{unresolvable}'")),
            "the refusal must name the identifier it rejected: {err}"
        );
        assert!(
            err.to_string().contains("recreate the virtual schema"),
            "the refusal must tell the operator how to repair it: {err}"
        );
    }
}

/// A Lakekeeper stand-in that answers every generic-table load with `load`.
async fn lakekeeper_answering(status: u16, load: &'static str) -> LakekeeperCatalogClient {
    let (uri, _) = lakehouse_catalog::exported_test_support::spawn_server(
        "application/json",
        move |request| {
            let path = request.split(' ').nth(1).unwrap_or_default();
            if path.starts_with("/catalog/v1/config") {
                (200, r#"{"defaults":{"prefix":"wh-id"}}"#.into())
            } else {
                (status, load.into())
            }
        },
    )
    .await;
    let creds = ConnectionCreds {
        warehouse: "wh".into(),
        use_vended_credentials: true,
        ..Default::default()
    };
    let concurrency = std::num::NonZeroUsize::new(2).unwrap();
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
        crate::adapter::parquet_directory::DirectoryOptions {
            merge_mode: crate::adapter::parquet_directory::MergeMode::FoldEveryFile,
            hive_partitioning: true,
        },
        concurrency,
    )
}

async fn generic_load_error(client: &LakekeeperCatalogClient) -> String {
    generic_load_error_with(
        client,
        ConnectionCreds {
            use_vended_credentials: true,
            ..Default::default()
        },
    )
    .await
}

async fn generic_load_error_with(
    client: &LakekeeperCatalogClient,
    creds: ConnectionCreds,
) -> String {
    let table = TableIdentifier {
        name: "ns.sales".into(),
        generic: true,
    };
    let storage = sample_storage();
    match client
        .load_for_scan(&table, connection_storage(&storage, &creds))
        .await
    {
        Ok(_) => panic!("the load must fail"),
        Err(error) => user_message(error),
    }
}

/// Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint
#[tokio::test]
async fn a_generic_table_the_catalog_no_longer_has_is_refused_with_the_refresh_hint() {
    let client = lakekeeper_answering(404, r#"{"error":{"code":404}}"#).await;

    let message = generic_load_error(&client).await;

    assert!(
        message.contains("ns.sales")
            && message.contains("no longer has")
            && message.contains("ALTER VIRTUAL SCHEMA ... REFRESH"),
        "{message}"
    );
}

/// Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint
#[tokio::test]
async fn a_generic_table_recreated_in_an_unreadable_format_is_refused_with_the_refresh_hint() {
    let client = lakekeeper_answering(
        200,
        r#"{"table":{"name":"sales","format":"lance","base-location":"s3://bucket/sales"}}"#,
    )
    .await;

    let message = generic_load_error(&client).await;

    assert!(
        message.contains("ns.sales")
            && message.contains("'lance'")
            && message.contains("ALTER VIRTUAL SCHEMA ... REFRESH"),
        "{message}"
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_generic_load_the_catalog_refuses_fails_the_query() {
    let client = lakekeeper_answering(403, r#"{"error":{"code":403}}"#).await;

    let message = generic_load_error(&client).await;

    assert!(
        message.contains("ns.sales") && message.contains("403"),
        "{message}"
    );
}

fn generic_storage_at(table_root: &str) -> GenericStorage {
    GenericStorage {
        table_root: table_root.into(),
        backend: sample_storage(),
    }
}

/// Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint
#[tokio::test]
async fn a_generic_table_opens_by_the_format_its_load_reports() {
    use crate::adapter::pushdown::test_support::vendored_delta_store;
    use crate::adapter::tests::parquet_fixture::{in_memory_store, nullable, parquet_bytes};

    let delta = vendored_delta_store("basic_partitioned").await;
    assert!(
        open_generic_files(
            GenericFormat::Delta,
            &generic_storage_at("s3://bucket/t/"),
            delta.clone()
        )
        .await
        .is_ok(),
        "a Delta load opens the Delta log"
    );

    let data = parquet_bytes(vec![nullable("id", arrow::datatypes::DataType::Int64)], 1);
    let parquet = in_memory_store(&[("t/part-0.parquet", &data)]).await;
    assert!(
        open_generic_files(
            GenericFormat::Parquet,
            &generic_storage_at("s3://bucket/t"),
            parquet.clone()
        )
        .await
        .is_ok(),
        "a Parquet load opens the directory"
    );
    assert!(
        open_generic_files(
            GenericFormat::Delta,
            &generic_storage_at("s3://bucket/t/"),
            parquet
        )
        .await
        .is_err(),
        "the reader follows the format: a directory without a log is no Delta table"
    );
}

/// Scenario: A generic table is read only with the credential Lakekeeper vends for it
#[tokio::test]
async fn a_generic_table_is_refused_before_any_request_once_vending_is_off() {
    // Every request would fail as a 500, so a refusal naming vending was decided before any.
    let client = lakekeeper_answering(500, "never asked").await;

    let message = generic_load_error_with(&client, ConnectionCreds::default()).await;

    assert!(
        message.contains("ns.sales")
            && message.contains("use_vended_credentials")
            && !message.contains("500"),
        "{message}"
    );
}
