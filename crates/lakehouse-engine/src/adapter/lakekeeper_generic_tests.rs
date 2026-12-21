use super::*;
use crate::adapter::pushdown::test_support::UNREACHABLE_CATALOG;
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

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_table_with_its_own_fault_is_skipped_across_listing_pages() {
    let (uri, _) = lakekeeper(|path| match path.rsplit('/').next() {
        Some("uncovered") => (200, sales_load("s3://bucket/sales", "s3://other/")),
        Some("nowhere") => (200, sales_load(" ", "s3://bucket/")),
        Some("absent") => (200, r#"{"table":{"format":"delta"}}"#.into()),
        _ => (404, r#"{"error":{}}"#.into()),
    })
    .await;

    let listing = listed(&client(&uri, true)).await.expect("each is skipped");

    let reasons = reasons(&listing);
    for (name, reason) in [
        ("uncovered", "s3://bucket/sales"),
        ("nowhere", "its base-location is empty"),
        ("absent", "its base-location is empty"),
        (
            "gone",
            "catalog reported it is not a loadable generic table",
        ),
        ("no_format", "generic table reports no format"),
    ] {
        assert!(
            reasons.iter().any(|(n, r)| n == name && r.contains(reason)),
            "{name}: {reasons:?}"
        );
    }
    assert!(
        !format!("{reasons:?}").contains(VENDED_SECRET),
        "{reasons:?}"
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_failing_catalog_or_storage_fails_the_request_without_the_credential() {
    for (status, body, cause) in [
        (500, "boom".to_string(), "500"),
        (
            200,
            sales_load("s3://bucket/sales", "s3://bucket/"),
            "s3://bucket/sales",
        ),
    ] {
        let (uri, _) = lakekeeper(move |_| (status, body.clone())).await;
        let message = listed(&client(&uri, true)).await.unwrap_err().to_string();
        assert!(
            message.contains("ns.uncovered") && message.contains(cause),
            "{message}"
        );
        assert!(!message.contains(VENDED_SECRET), "{message}");
    }
}

/// Scenario: A generic table is read only with the credential Lakekeeper vends for it
#[tokio::test]
async fn without_vending_no_generic_table_is_loaded() {
    let ident = CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: "sales".into(),
    };
    let opened = client(UNREACHABLE_CATALOG, false)
        .open_generic(&ident)
        .await;
    assert_eq!(
        opened.unwrap().err(),
        Some(GenericTableFault::Refused(NEEDS_VENDING.into()))
    );
}

/// Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint
#[tokio::test]
async fn a_load_refused_with_403_is_no_stale_table() {
    let (uri, _) = lakekeeper(|_| (403, r#"{"error":{}}"#.into())).await;
    let ident = CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: "sales".into(),
    };
    let opened = client(&uri, true).open_generic(&ident).await.unwrap();
    assert!(matches!(opened.err(), Some(GenericTableFault::Refused(_))));
}

/// A Lakekeeper stand-in whose namespace `ns` lists exactly `identifiers`, each answered by `load`.
async fn lakekeeper_listing(
    identifiers: &'static str,
    load: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
) -> String {
    let (uri, _) = spawn_server("application/json", move |request| {
        let path = request.split(' ').nth(1).unwrap_or_default();
        if path.starts_with("/catalog/v1/config") {
            (200, format!(r#"{{"defaults":{{"prefix":"{PREFIX}"}}}}"#))
        } else if path.contains("/namespaces?parent=") {
            (200, r#"{"namespaces":[]}"#.into())
        } else if path.ends_with("/namespaces/ns/tables") {
            (200, r#"{"identifiers":[]}"#.into())
        } else if path.ends_with("/namespaces/ns/generic-tables") {
            (200, identifiers.into())
        } else {
            load(path)
        }
    })
    .await;
    uri
}

fn file_table_load(format: &str) -> String {
    sales_load("s3://bucket/scans", "s3://bucket/").replace(
        r#""format":"delta""#,
        &format!(r#""format":"{format}","doc":"Signed contracts""#),
    )
}

fn adls_load(sas: &str) -> String {
    format!(
        r#"{{"table":{{"name":"scans","format":"pdf",
            "base-location":"abfss://fs@acct.dfs.core.windows.net/docs/scans"}},
            "config":{{}},
            "storage-credentials":[{{"prefix":"abfss://fs@acct.dfs.core.windows.net/docs",
                "config":{{"adls.sas-token.acct.dfs.core.windows.net":"{sas}"}}}}]}}"#
    )
}

/// Scenario: A generic table of another format is listed as a file table
#[tokio::test]
async fn a_file_table_is_declared_with_fixed_columns_without_reading_storage() {
    let uri = lakekeeper_listing(
        r#"{"identifiers":[{"namespace":["ns"],"name":"scans","format":"pdf"}]}"#,
        |_| (200, file_table_load("pdf")),
    )
    .await;

    // The vended endpoint refuses every connection, so any object read would fail the listing.
    let listing = listed(&client(&uri, true))
        .await
        .expect("the file table is listed");

    assert!(listing.skipped.is_empty(), "{:?}", listing.skipped);
    let [table] = listing.tables.as_slice() else {
        panic!("one table: {:?}", listing.tables);
    };
    assert_eq!(table.format, lakehouse_catalog::TableFormat::Files);
    assert_eq!(table.comment.as_deref(), Some("Signed contracts"));
    let declared: Vec<(String, String, bool, Option<usize>)> = table
        .columns
        .iter()
        .map(|column| {
            let note = crate::adapter::column_notes::ColumnDeclaration::read(
                "SCANS",
                &column.name,
                column.declaration.as_deref(),
            )
            .expect("each column carries its declaration");
            (
                column.name.clone(),
                note.source_type.arrow_type,
                note.source_type.nullable,
                note.partition,
            )
        })
        .collect();
    let column =
        |name: &str, tag: &str, partition| (name.to_string(), tag.to_string(), false, partition);
    assert_eq!(
        declared,
        vec![
            column("FILE_PATH", "utf8", None),
            column("FILE_SIZE", "decimal128(18,0)", None),
            column("LAST_MODIFIED", "timestamp_us", Some(0)),
            column("CONTENT_TYPE", "utf8", Some(1)),
            column("FILE_URL", "utf8", None),
        ]
    );
}

/// Scenario: A generic table the adapter cannot read is skipped with its reason
#[tokio::test]
async fn only_a_missing_format_and_iceberg_are_skipped() {
    let uri = lakekeeper_listing(
        r#"{"identifiers":[
            {"namespace":["ns"],"name":"no_format","format":null},
            {"namespace":["ns"],"name":"ice","format":"ICEBERG"},
            {"namespace":["ns"],"name":"lance_t","format":"lance"}]}"#,
        |_| (200, file_table_load("lance")),
    )
    .await;

    let listing = listed(&client(&uri, true))
        .await
        .expect("the listing completes");

    assert_eq!(
        reasons(&listing),
        vec![
            (
                "no_format".to_string(),
                "generic table reports no format".to_string()
            ),
            (
                "ice".to_string(),
                "generic table format 'ICEBERG' is not readable as a generic table; register \
                 it as an Iceberg table"
                    .to_string()
            ),
        ]
    );
    assert_eq!(
        listing
            .tables
            .iter()
            .map(|table| table.ident.name.as_str())
            .collect::<Vec<_>>(),
        vec!["lance_t"],
        "a former lance skip is a file table"
    );
}

/// Scenario: An ADLS file table whose SAS permits writes is refused
#[tokio::test]
async fn an_adls_file_table_whose_sas_permits_more_than_read_and_list_is_skipped() {
    // The expected skip reason, or `None` for an admitted table.
    for (sas, skipped) in [
        ("sv=2023-11-03&sr=d&sp=rl&sig=SECRETSIG", None),
        ("sv=2023-11-03&sr=d&sp=r&sig=SECRETSIG", None),
        (
            "sv=2023-11-03&sr=d&sp=rawdl&sig=SECRETSIG",
            Some("permits more than"),
        ),
        ("sv=2023-11-03&sr=d&sig=SECRETSIG", Some("cannot be read")),
        (
            "sv=2023-11-03&sr=d&sp=r%3Fl&sig=SECRETSIG",
            Some("cannot be read"),
        ),
        (
            "sv=2023-11-03&sr=d&sp=rz&sig=SECRETSIG",
            Some("cannot be read"),
        ),
    ] {
        let load = adls_load(sas);
        let uri = lakekeeper_listing(
            r#"{"identifiers":[{"namespace":["ns"],"name":"scans","format":"pdf"}]}"#,
            move |_| (200, load.clone()),
        )
        .await;

        let listing = listed(&client(&uri, true))
            .await
            .expect("the listing completes");

        assert_eq!(
            listing.tables.len(),
            usize::from(skipped.is_none()),
            "{sas}: {listing:?}"
        );
        if let Some(expected) = skipped {
            let [(_, reason)] = reasons(&listing).try_into().expect("one skip");
            assert!(
                reason.contains(expected)
                    && reason.contains("read and list")
                    && reason.contains("read-only"),
                "{sas}: {reason}"
            );
            assert!(
                !reason.contains("SECRETSIG") && !reason.contains(sas),
                "{reason}"
            );
        }
    }
}
