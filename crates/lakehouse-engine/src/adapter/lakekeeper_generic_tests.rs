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

#[test]
fn a_file_table_declares_its_fixed_columns() {
    let ident = CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: "scans".into(),
    };

    let table = file_table(ident.clone(), "s3://bucket/scans");

    assert_eq!((table.ident, table.format), (ident, TableFormat::Files));
    assert_eq!(table.storage_location.as_deref(), Some("s3://bucket/scans"));
    let declared: Vec<(String, String, bool, Option<usize>)> = table
        .columns
        .iter()
        .map(|column| {
            let note =
                ColumnDeclaration::read("SCANS", &column.name, column.declaration.as_deref())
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

#[test]
fn an_adls_file_url_needs_a_sas_that_permits_only_read_and_list() {
    // The expected refusal, or `None` for an admitted SAS.
    for (sas, refused) in [
        ("sv=2023-11-03&sr=d&sp=rl&sig=SECRETSIG", None),
        ("?sv=2023-11-03&sr=d&sp=r&sig=SECRETSIG", None),
        (
            "sv=2023-11-03&sr=d&sp=rawdl&sig=SECRETSIG",
            Some("permits more than read and list (permissions 'rawdl')"),
        ),
        ("sv=2023-11-03&sr=d&sig=SECRETSIG", Some("cannot be read")),
        (
            "sv=2023-11-03&sr=d&sp=&sig=SECRETSIG",
            Some("cannot be read"),
        ),
        (
            "sv=2023-11-03&sr=d&sp=r%3Fl&sig=SECRETSIG",
            Some("cannot be read"),
        ),
        (
            "sv=2023-11-03&sr=d&sp=rz&sig=SECRETSIG",
            Some("cannot be read"),
        ),
    ] {
        let verdict = admits_file_urls(&AdlsCred::Sas(sas.into()));
        match refused {
            None => assert_eq!(verdict, Ok(()), "{sas}"),
            Some(expected) => {
                let reason = verdict.expect_err(sas);
                assert!(
                    reason.contains(expected) && reason.contains("read-only"),
                    "{sas}: {reason}"
                );
                assert!(!reason.contains("SECRETSIG"), "{reason}");
            }
        }
    }
    let account_key = admits_file_urls(&AdlsCred::AccountKey("ACCOUNT-KEY".into()));
    assert!(
        account_key
            .is_err_and(|reason| reason.contains("no SAS") && !reason.contains("ACCOUNT-KEY"))
    );
}
