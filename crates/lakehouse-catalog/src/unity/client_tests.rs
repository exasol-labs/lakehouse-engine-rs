use super::*;
use crate::test_support::base_creds;
use crate::unity::mock_server::spawn;
use crate::{CatalogClient, CatalogTableIdent, CatalogTableType, ColumnSourceType, TableFormat};
use exasol_udf_sdk::error::UdfError;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const PAT_SENTINEL: &str = "PAT_SECRET_SENTINEL_VALUE";

/// `raw_format_member` is a JSON fragment with trailing comma, or `""` to omit it.
fn table_body_with_raw_format(raw_format_member: &str) -> String {
    format!(
        r#"{{"name":"orders","catalog_name":"cat","schema_name":"sch","full_name":"cat.sch.orders","table_type":"MANAGED",{raw_format_member}"storage_location":"s3://bucket/orders","table_id":"uuid-1","columns":[]}}"#
    )
}

fn orders_ident() -> CatalogTableIdent {
    CatalogTableIdent {
        namespace: vec!["cat".to_string(), "sch".to_string()],
        name: "orders".to_string(),
    }
}

fn tables_page_body() -> String {
    r#"{"tables":[
        {"name":"orders","catalog_name":"cat","schema_name":"sch","full_name":"cat.sch.orders","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://bucket/orders","table_id":"uuid-1","columns":[
            {"name":"id","type_name":"LONG","type_text":"bigint","type_precision":0,"type_scale":0,"position":0},
            {"name":"amount","type_name":"DECIMAL","type_text":"decimal(10,2)","type_json":"{\"name\":\"amount\",\"type\":\"decimal(10,2)\",\"nullable\":true,\"metadata\":{}}","type_precision":0,"type_scale":0,"position":1}
        ]},
        {"name":"orders_summary","catalog_name":"cat","schema_name":"sch","full_name":"cat.sch.orders_summary","table_type":"VIEW","data_source_format":null,"columns":[
            {"name":"total","type_name":"DOUBLE"}
        ]}
    ]}"#
    .to_string()
}

fn single_table_body() -> String {
    r#"{"name":"orders","catalog_name":"cat","schema_name":"sch","full_name":"cat.sch.orders","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://bucket/orders","table_id":"uuid-1","columns":[
        {"name":"id","type_name":"LONG","partition_index":0},
        {"name":"amount","type_name":"DECIMAL","type_text":"decimal(10,2)","type_json":"{\"name\":\"amount\",\"type\":\"decimal(10,2)\",\"nullable\":true,\"metadata\":{}}"}
    ]}"#
    .to_string()
}

fn empty_tables_body() -> String {
    r#"{"tables":[]}"#.to_string()
}

#[tokio::test]
async fn lists_tables_in_catalog_schema() {
    let server = spawn(|_req| (200, tables_page_body())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let listing = session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("list failed");

    assert_eq!(
        listing
            .tables
            .iter()
            .map(|table| table.ident.name.as_str())
            .collect::<Vec<_>>(),
        vec!["orders"],
        "the VIEW entry is routed to skipped, not returned"
    );

    let orders = &listing.tables[0];
    assert_eq!(
        orders.ident.namespace,
        vec!["cat".to_string(), "sch".to_string()]
    );
    assert_eq!(orders.table_type, CatalogTableType::Table);
    assert_eq!(
        orders.storage_location.as_deref(),
        Some("s3://bucket/orders")
    );
    assert_eq!(
        orders
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "amount"]
    );
    assert_eq!(
        orders.columns[1].source_type,
        ColumnSourceType::Unity {
            type_json: Some(
                r#"{"name":"amount","type":"decimal(10,2)","nullable":true,"metadata":{}}"#
                    .to_string()
            ),
        }
    );

    assert_eq!(
        listing.skipped,
        vec![SkippedTable {
            ident: CatalogTableIdent {
                namespace: vec!["cat".to_string(), "sch".to_string()],
                name: "orders_summary".to_string(),
            },
            reason: SkipReason::NotDeltaBaseTable {
                detail: "table_type=VIEW".to_string(),
            },
        }],
        "the VIEW entry is skipped with its table_type reason"
    );

    let requests = server.requests();
    assert_eq!(
        requests.len(),
        1,
        "one list request, no per-table get-table"
    );
    assert!(
        requests[0]
            .target
            .starts_with("/api/2.1/unity-catalog/tables?"),
        "addresses the standard tables endpoint: {}",
        requests[0].target
    );
    assert!(requests[0].target.contains("catalog_name=cat"));
    assert!(requests[0].target.contains("schema_name=sch"));
    assert!(
        !requests[0].target.contains("omit_columns"),
        "must not set omit_columns: {}",
        requests[0].target
    );
}

/// Scenario: A scoped refresh lists Unity table names without columns and loads only the requested tables
#[test]
fn identifier_listing_query_omits_columns_properties_and_username() {
    assert_eq!(
        identifier_listing_query("cat", "sch"),
        [
            ("catalog_name", "cat"),
            ("schema_name", "sch"),
            ("omit_columns", "true"),
            ("omit_properties", "true"),
            ("omit_username", "true"),
        ]
    );
}

#[tokio::test]
async fn includes_managed_and_external_delta_base_tables() {
    let body = r#"{"tables":[
        {"name":"orders","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://bucket/orders","columns":[]},
        {"name":"external_orders","table_type":"EXTERNAL","data_source_format":"DELTA","storage_location":"s3://bucket/external_orders","columns":[]},
        {"name":"orders_clone","table_type":"MANAGED_SHALLOW_CLONE","data_source_format":"DELTA","storage_location":"s3://bucket/orders_clone","columns":[]},
        {"name":"external_orders_clone","table_type":"EXTERNAL_SHALLOW_CLONE","data_source_format":"DELTA","storage_location":"s3://bucket/external_orders_clone","columns":[]}
    ]}"#
    .to_string();
    let server = spawn(move |_req| (200, body.clone())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let listing = session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("list failed");

    assert!(
        listing.skipped.is_empty(),
        "every MANAGED/EXTERNAL DELTA entry, shallow clones included, admits as a Delta base table"
    );
    assert_eq!(
        listing
            .tables
            .iter()
            .map(|table| table.ident.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "orders",
            "external_orders",
            "orders_clone",
            "external_orders_clone"
        ],
        "the MANAGED, EXTERNAL, MANAGED_SHALLOW_CLONE, and EXTERNAL_SHALLOW_CLONE entries are all returned"
    );
    for table in &listing.tables {
        assert_eq!(table.table_type, CatalogTableType::Table);
    }
}

#[tokio::test]
async fn skips_view_unplannable_format_and_other_type_with_reason() {
    let body = r#"{"tables":[
        {"name":"orders_summary","table_type":"VIEW","data_source_format":null,"columns":[]},
        {"name":"legacy_orders","table_type":"MANAGED","data_source_format":"ICEBERG","columns":[]},
        {"name":"streaming_orders","table_type":"STREAMING_TABLE","data_source_format":"DELTA","columns":[]}
    ]}"#
    .to_string();
    let server = spawn(move |_req| (200, body.clone())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let listing = session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("list failed");

    assert!(
        listing.tables.is_empty(),
        "none of the VIEW, non-DELTA, or other-type entries are Delta base tables"
    );
    assert_eq!(
        listing.skipped,
        vec![
            SkippedTable {
                ident: CatalogTableIdent {
                    namespace: vec!["cat".to_string(), "sch".to_string()],
                    name: "orders_summary".to_string(),
                },
                reason: SkipReason::NotDeltaBaseTable {
                    detail: "table_type=VIEW".to_string(),
                },
            },
            SkippedTable {
                ident: CatalogTableIdent {
                    namespace: vec!["cat".to_string(), "sch".to_string()],
                    name: "legacy_orders".to_string(),
                },
                reason: SkipReason::NotDeltaBaseTable {
                    detail: "data_source_format=ICEBERG".to_string(),
                },
            },
            SkippedTable {
                ident: CatalogTableIdent {
                    namespace: vec!["cat".to_string(), "sch".to_string()],
                    name: "streaming_orders".to_string(),
                },
                reason: SkipReason::NotDeltaBaseTable {
                    detail: "table_type=STREAMING_TABLE".to_string(),
                },
            },
        ]
    );
}

#[tokio::test]
async fn loads_table_metadata_with_columns() {
    let server = spawn(|_req| (200, single_table_body())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());
    let ident = CatalogTableIdent {
        namespace: vec!["cat".to_string(), "sch".to_string()],
        name: "orders".to_string(),
    };

    let table = session.load_table(&ident).await.expect("load failed");

    assert_eq!(table.ident, ident);
    assert_eq!(
        table
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "amount"]
    );
    assert_eq!(
        table.columns[1].source_type,
        ColumnSourceType::Unity {
            type_json: Some(
                r#"{"name":"amount","type":"decimal(10,2)","nullable":true,"metadata":{}}"#
                    .to_string()
            ),
        }
    );

    let requests = server.requests();
    assert_eq!(requests[0].method, "GET");
    assert_eq!(
        requests[0].target,
        "/api/2.1/unity-catalog/tables/cat.sch.orders"
    );
}

#[tokio::test]
async fn loads_table_percent_encodes_reserved_full_name_segments() {
    let server = spawn(|_req| (200, single_table_body())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());
    let ident = CatalogTableIdent {
        namespace: vec!["cat".to_string(), "sch".to_string()],
        name: "weird/name #1".to_string(),
    };

    session.load_table(&ident).await.expect("load failed");

    let requests = server.requests();
    assert_eq!(
        requests[0].target, "/api/2.1/unity-catalog/tables/cat.sch.weird%2Fname%20%231",
        "reserved characters in the dotted full name are percent-encoded within the one path segment, dots kept literal"
    );
}

#[tokio::test]
async fn follows_pagination_across_pages() {
    let server = spawn(|req| {
        if req.target.contains("page_token=") {
            (
                200,
                r#"{"tables":[{"name":"t2","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://b/t2","columns":[]}]}"#
                    .to_string(),
            )
        } else {
            (
                200,
                r#"{"tables":[{"name":"t1","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://b/t1","columns":[]}],"next_page_token":"PAGE2"}"#
                    .to_string(),
            )
        }
    })
    .await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let listing = session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("list failed");

    assert_eq!(
        listing
            .tables
            .iter()
            .map(|table| table.ident.name.as_str())
            .collect::<Vec<_>>(),
        vec!["t1", "t2"],
        "every page's entries are returned in page order"
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 2, "one request per page");
    assert!(!requests[0].target.contains("page_token="));
    assert!(requests[1].target.contains("page_token=PAGE2"));
}

#[tokio::test]
async fn request_failure_is_credential_safe_error() {
    // The mock echoes the received bearer into its error body.
    let server = spawn(|req| {
        (
            500,
            format!(
                "internal error saw {}",
                req.authorization.clone().unwrap_or_default()
            ),
        )
    })
    .await;
    let mut creds = base_creds();
    creds.token = Some(PAT_SENTINEL.to_string());
    let session = UnityCatalogSession::new(&server.base_url, creds);

    let err = session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect_err("a 500 must surface an error");

    let UdfError::User(msg) = err else {
        panic!("expected a UdfError::User variant");
    };
    assert!(
        msg.contains("list tables"),
        "error names the request kind: {msg}"
    );
    assert!(msg.contains("500"), "error carries the status: {msg}");
    assert!(
        !msg.contains(PAT_SENTINEL),
        "the bearer token must be stripped from the error: {msg}"
    );
}

/// Scenario: The client surfaces a transport or HTTP-status failure as a clear, credential-safe error
#[tokio::test]
async fn a_failed_get_table_names_the_table() {
    const MINTED_SENTINEL: &str = "MINTED_BEARER_SENTINEL_VALUE";
    const CLIENT_ID_SENTINEL: &str = "CLIENT_ID_SENTINEL_VALUE";
    const CLIENT_SECRET_SENTINEL: &str = "CLIENT_SECRET_SENTINEL_VALUE";
    const SCOPE_SENTINEL: &str = "SCOPE_SENTINEL_VALUE";

    let server = spawn(|req| {
        if req.target.ends_with("/oidc/v1/token") {
            return (
                200,
                format!(
                    r#"{{"access_token":"{MINTED_SENTINEL}","token_type":"Bearer","expires_in":3600}}"#
                ),
            );
        }
        (
            500,
            format!(
                "internal error saw {} client {CLIENT_ID_SENTINEL} secret {CLIENT_SECRET_SENTINEL} \
                 scope {SCOPE_SENTINEL}",
                req.authorization.clone().unwrap_or_default()
            ),
        )
    })
    .await;
    let mut pat = base_creds();
    pat.token = Some(PAT_SENTINEL.to_string());
    let mut oauth = base_creds();
    oauth.client_id = Some(CLIENT_ID_SENTINEL.to_string());
    oauth.client_secret = Some(CLIENT_SECRET_SENTINEL.to_string());
    oauth.scope = Some(SCOPE_SENTINEL.to_string());
    let ident = orders_ident();

    let modes = [
        (pat, vec![PAT_SENTINEL]),
        (
            oauth,
            vec![
                MINTED_SENTINEL,
                CLIENT_ID_SENTINEL,
                CLIENT_SECRET_SENTINEL,
                SCOPE_SENTINEL,
            ],
        ),
    ];

    for (creds, secrets) in modes {
        let session = UnityCatalogSession::new(&server.base_url, creds);
        let load_err = session
            .load_table(&ident)
            .await
            .expect_err("a 500 must surface an error");
        let load_listed_err = session
            .load_listed_tables(std::slice::from_ref(&ident))
            .await
            .expect_err("a 500 must surface an error");

        let commits_err = session
            .catalog_commits(&ident)
            .await
            .expect_err("a 500 must surface an error");

        for (err, attempted) in [
            (
                load_err,
                "failed to load Unity Catalog table 'cat.sch.orders'",
            ),
            (
                load_listed_err,
                "failed to load Unity Catalog table 'cat.sch.orders'",
            ),
            (
                commits_err,
                "failed to load the catalog commits of Unity Catalog table 'cat.sch.orders'",
            ),
        ] {
            let UdfError::User(msg) = err else {
                panic!("expected a UdfError::User variant");
            };
            assert!(msg.contains(attempted), "error names the table: {msg}");
            assert!(msg.contains("500"), "error carries the status: {msg}");
            for secret in &secrets {
                assert!(
                    !msg.contains(secret),
                    "no credential value may appear in the error: {msg}"
                );
            }
        }
    }
}

/// Scenario: Every catalog request kind is bounded and retried
#[tokio::test]
async fn every_unity_request_kind_succeeds_after_one_503() {
    let list_attempts = Arc::new(AtomicUsize::new(0));
    let get_attempts = Arc::new(AtomicUsize::new(0));
    let creds_attempts = Arc::new(AtomicUsize::new(0));
    let commits_attempts = Arc::new(AtomicUsize::new(0));
    let (list_counter, get_counter, creds_counter, commits_counter) = (
        list_attempts.clone(),
        get_attempts.clone(),
        creds_attempts.clone(),
        commits_attempts.clone(),
    );
    let server = spawn(move |req| {
        if req.target.starts_with("/api/2.1/unity-catalog/delta/v1/") {
            match commits_counter.fetch_add(1, Ordering::SeqCst) {
                0 => (503, String::new()),
                _ => (200, r#"{"latest-table-version":1,"commits":[]}"#.to_string()),
            }
        } else if req.target.starts_with("/api/2.1/unity-catalog/tables/") {
            match get_counter.fetch_add(1, Ordering::SeqCst) {
                0 => (503, String::new()),
                _ => (200, single_table_body()),
            }
        } else if req.method == "POST" {
            match creds_counter.fetch_add(1, Ordering::SeqCst) {
                0 => (503, String::new()),
                _ => (
                    200,
                    r#"{"aws_temp_credentials":{"access_key_id":"AK","secret_access_key":"SK","session_token":"ST"}}"#
                        .to_string(),
                ),
            }
        } else {
            match list_counter.fetch_add(1, Ordering::SeqCst) {
                0 => (503, String::new()),
                _ => (200, tables_page_body()),
            }
        }
    })
    .await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("table listing succeeds once the retry succeeds");
    session
        .load_table(&orders_ident())
        .await
        .expect("get-table succeeds once the retry succeeds");
    session
        .temporary_table_credentials("table-uuid-1", "READ")
        .await
        .expect("temporary-credentials succeeds once the retry succeeds");
    session
        .catalog_commits(&orders_ident())
        .await
        .expect("catalog commits load once the retry succeeds");

    assert_eq!(
        list_attempts.load(Ordering::SeqCst),
        2,
        "list tables retried once"
    );
    assert_eq!(
        get_attempts.load(Ordering::SeqCst),
        2,
        "get-table retried once"
    );
    assert_eq!(
        creds_attempts.load(Ordering::SeqCst),
        2,
        "temporary-credentials retried once"
    );
    assert_eq!(
        commits_attempts.load(Ordering::SeqCst),
        2,
        "catalog commits retried once"
    );
}

#[tokio::test]
async fn identical_request_shape_oss_and_databricks() {
    let oss = spawn(|_req| (200, empty_tables_body())).await;
    let databricks = spawn(|_req| (200, empty_tables_body())).await;

    let oss_session = UnityCatalogSession::new(&oss.base_url, base_creds());
    let mut databricks_creds = base_creds();
    databricks_creds.token = Some("dbx-pat".to_string());
    let databricks_session = UnityCatalogSession::new(&databricks.base_url, databricks_creds);

    oss_session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("oss list failed");
    databricks_session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("databricks list failed");

    let oss_reqs = oss.requests();
    let databricks_reqs = databricks.requests();
    assert_eq!(oss_reqs[0].method, databricks_reqs[0].method);
    assert_eq!(
        oss_reqs[0].target, databricks_reqs[0].target,
        "request shape must be identical across OSS and Databricks"
    );
    assert_eq!(
        oss_reqs[0].authorization, None,
        "the OSS auth-off session sends no Authorization header"
    );
    assert_eq!(
        databricks_reqs[0].authorization.as_deref(),
        Some("Bearer dbx-pat"),
        "only the resolved auth strategy differs"
    );
}

#[tokio::test]
async fn posts_temporary_table_credentials() {
    let server = spawn(|_req| {
        (
            200,
            r#"{"aws_temp_credentials":{"access_key_id":"AK","secret_access_key":"SK","session_token":"ST"}}"#
                .to_string(),
        )
    })
    .await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let vended = session
        .temporary_table_credentials("table-uuid-1", "READ")
        .await
        .expect("post failed");

    assert_eq!(
        vended
            .aws_temp_credentials
            .expect("aws credentials")
            .access_key_id,
        "AK"
    );
    let requests = server.requests();
    assert_eq!(requests[0].method, "POST");
    assert_eq!(
        requests[0].target,
        "/api/2.1/unity-catalog/temporary-table-credentials"
    );
    assert!(
        requests[0].body.contains("table-uuid-1"),
        "body carries the table_id: {}",
        requests[0].body
    );
    assert!(
        requests[0].body.contains("READ"),
        "body carries the operation: {}",
        requests[0].body
    );
}

#[tokio::test]
async fn list_tables_tags_each_admitted_table_by_its_own_format() {
    let body = r#"{"tables":[
        {"name":"orders","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://b/orders","table_id":"uuid-managed","columns":[]},
        {"name":"external_orders","table_type":"EXTERNAL","data_source_format":"DELTA","storage_location":"s3://b/external","table_id":"uuid-external","columns":[]},
        {"name":"raw_orders","table_type":"EXTERNAL","data_source_format":"PARQUET","storage_location":"s3://b/raw","table_id":"uuid-parquet","columns":[
            {"name":"region","type_name":"STRING","partition_index":1},
            {"name":"payload","type_name":"STRING"},
            {"name":"event_date","type_name":"DATE","partition_index":0}
        ]},
        {"name":"orders_summary","table_type":"VIEW","data_source_format":null,"columns":[]},
        {"name":"legacy_orders","table_type":"MANAGED","data_source_format":"ICEBERG","table_id":"uuid-iceberg","columns":[]}
    ]}"#
    .to_string();
    let server = spawn(move |_req| (200, body.clone())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let listing = session
        .list_tables(&["cat".to_string(), "sch".to_string()], &|_| true)
        .await
        .expect("list failed");

    assert_eq!(
        listing
            .tables
            .iter()
            .map(|table| (table.ident.name.as_str(), table.format))
            .collect::<Vec<_>>(),
        vec![
            ("orders", TableFormat::Delta),
            ("external_orders", TableFormat::Delta),
            ("raw_orders", TableFormat::Parquet),
        ],
        "each admitted entry carries its own format tag"
    );
    assert_eq!(
        listing
            .tables
            .iter()
            .map(|table| table.vended_credential_key.as_deref())
            .collect::<Vec<_>>(),
        vec![
            Some("uuid-managed"),
            Some("uuid-external"),
            Some("uuid-parquet")
        ],
        "each admitted entry carries its own vending key"
    );
    assert_eq!(
        listing
            .skipped
            .iter()
            .map(|skipped| (skipped.ident.name.as_str(), &skipped.reason))
            .collect::<Vec<_>>(),
        vec![
            (
                "orders_summary",
                &SkipReason::NotDeltaBaseTable {
                    detail: "table_type=VIEW".to_string()
                }
            ),
            (
                "legacy_orders",
                &SkipReason::NotDeltaBaseTable {
                    detail: "data_source_format=ICEBERG".to_string()
                }
            ),
        ],
        "an ICEBERG base table is skipped, not tagged"
    );
    assert_eq!(
        listing.tables[2].partition_columns,
        vec!["event_date".to_string(), "region".to_string()],
        "partition columns are reported in partition_index order"
    );
}

#[tokio::test]
async fn load_table_returns_format_tag_vending_key_partition_columns_and_ordered_columns() {
    let server = spawn(|_req| (200, single_table_body())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let table = session
        .load_table(&orders_ident())
        .await
        .expect("load failed");

    assert_eq!(table.format, TableFormat::Delta);
    assert_eq!(table.vended_credential_key.as_deref(), Some("uuid-1"));
    assert_eq!(
        table.partition_columns,
        vec!["id".to_string()],
        "partition columns are reported in partition_index order"
    );
    assert_eq!(
        table
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "amount"],
        "declared column order is preserved"
    );
}

#[tokio::test]
async fn load_table_maps_the_uppercase_iceberg_and_parquet_formats_to_their_tags() {
    for (raw_format, expected) in [
        ("ICEBERG", TableFormat::Iceberg),
        ("PARQUET", TableFormat::Parquet),
    ] {
        let body = table_body_with_raw_format(&format!(r#""data_source_format":"{raw_format}","#));
        let server = spawn(move |_req| (200, body.clone())).await;
        let session = UnityCatalogSession::new(&server.base_url, base_creds());

        let table = session
            .load_table(&orders_ident())
            .await
            .expect("the table loads under its own tag");

        assert_eq!(table.format, expected, "{raw_format}");
    }
}

/// Scenario: The catalog-client trait keeps Unity Catalog's type mapping, format tag, and vending key opaque to the engine
#[tokio::test]
async fn load_table_refuses_an_absent_or_unrecognized_data_source_format() {
    for (raw_format_member, expected_value) in [
        (r#""data_source_format":"CSV","#, "CSV"),
        (r#""data_source_format":"JSON","#, "JSON"),
        (r#""data_source_format":"DELTASHARING","#, "DELTASHARING"),
        (r#""data_source_format":"delta","#, "delta"),
        (r#""data_source_format":null,"#, ABSENT_DATA_SOURCE_FORMAT),
        (r#""data_source_format":"","#, ABSENT_DATA_SOURCE_FORMAT),
        ("", ABSENT_DATA_SOURCE_FORMAT),
    ] {
        let body = table_body_with_raw_format(raw_format_member);
        let server = spawn(move |_req| (200, body.clone())).await;
        let session = UnityCatalogSession::new(&server.base_url, base_creds());

        let err = session
            .load_table(&orders_ident())
            .await
            .expect_err(&format!("{raw_format_member} must be refused, not tagged"));

        let UdfError::User(msg) = err else {
            panic!("expected a UdfError::User variant for {raw_format_member}");
        };
        assert!(
            msg.contains("cat.sch.orders"),
            "the refusal names the table: {msg}"
        );
        assert!(
            msg.contains(&format!("data_source_format={expected_value}")),
            "the refusal names the offending value verbatim: {msg}"
        );
    }
}

#[tokio::test]
async fn load_table_format_refusal_carries_no_credential() {
    let body = table_body_with_raw_format(r#""data_source_format":"CSV","#);
    let server = spawn(move |_req| (200, body.clone())).await;
    let mut creds = base_creds();
    creds.token = Some(PAT_SENTINEL.to_string());
    let session = UnityCatalogSession::new(&server.base_url, creds);

    let err = session
        .load_table(&orders_ident())
        .await
        .expect_err("a CSV table must be refused");

    let UdfError::User(msg) = err else {
        panic!("expected a UdfError::User variant");
    };
    assert!(
        !msg.contains(PAT_SENTINEL),
        "the bearer token must not reach the format refusal: {msg}"
    );
}

#[tokio::test]
async fn a_whitespace_only_table_id_projects_to_an_absent_vending_key() {
    let body = r#"{"name":"orders","catalog_name":"cat","schema_name":"sch","full_name":"cat.sch.orders","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://bucket/orders","table_id":"   ","columns":[]}"#.to_string();
    let server = spawn(move |_req| (200, body.clone())).await;
    let session = UnityCatalogSession::new(&server.base_url, base_creds());

    let table = session
        .load_table(&orders_ident())
        .await
        .expect("load failed");

    assert_eq!(
        table.vended_credential_key, None,
        "a whitespace-only table_id must project to an absent vending key"
    );
}

#[test]
fn neutral_table_reports_an_absent_vending_key_rather_than_an_empty_one() {
    for raw_key_member in ["", r#""table_id":null,"#, r#""table_id":"","#] {
        let body = format!(
            r#"{{"name":"orders","table_type":"MANAGED","data_source_format":"DELTA",{raw_key_member}"columns":[]}}"#
        );
        let info: TableInfo = serde_json::from_str(&body).expect("wire body parses");

        let table = neutral_table(orders_ident(), info, TableFormat::Delta);

        assert_eq!(
            table.vended_credential_key, None,
            "`{raw_key_member}` must project to an absent key, not an empty one"
        );
    }
}

#[test]
fn neutral_table_carries_the_wire_properties_verbatim_and_an_absent_map_as_empty() {
    let reported = std::collections::BTreeMap::from([
        ("delta.columnMapping.mode".to_string(), "name".to_string()),
        ("Owner Note".to_string(), " kept verbatim ".to_string()),
    ]);
    let cases = [
        (
            r#""properties":{"delta.columnMapping.mode":"name","Owner Note":" kept verbatim "},"#,
            reported,
        ),
        (r#""properties":{},"#, Default::default()),
        (r#""properties":null,"#, Default::default()),
        ("", Default::default()),
    ];
    for (raw_properties_member, expected) in cases {
        let body = format!(
            r#"{{"name":"orders","table_type":"MANAGED","data_source_format":"DELTA",{raw_properties_member}"columns":[]}}"#
        );
        let info: TableInfo = serde_json::from_str(&body).expect("wire body parses");

        let table = neutral_table(orders_ident(), info, TableFormat::Delta);

        assert_eq!(table.properties, expected, "`{raw_properties_member}`");
    }
}

#[test]
fn admission_admits_delta_and_parquet_base_tables_and_names_every_refusal() {
    let skip = |detail: &str| {
        Err(SkipReason::NotDeltaBaseTable {
            detail: detail.to_string(),
        })
    };
    let mut cases = vec![
        ("MANAGED", Some("DELTA"), Ok(TableFormat::Delta)),
        ("EXTERNAL", Some("PARQUET"), Ok(TableFormat::Parquet)),
        (
            "MANAGED_SHALLOW_CLONE",
            Some("DELTA"),
            Ok(TableFormat::Delta),
        ),
        (
            "EXTERNAL_SHALLOW_CLONE",
            Some("DELTA"),
            Ok(TableFormat::Delta),
        ),
        ("MANAGED", None, skip("data_source_format=absent")),
    ];
    for raw in ["VIEW", "MATERIALIZED_VIEW", "STREAMING_TABLE", "FOREIGN"] {
        cases.push((raw, Some("DELTA"), skip(&format!("table_type={raw}"))));
    }
    for format in ["ICEBERG", "CSV", "delta", "Delta", "parquet", "Parquet"] {
        cases.push((
            "EXTERNAL",
            Some(format),
            skip(&format!("data_source_format={format}")),
        ));
    }

    for (table_type, format, expected) in cases {
        assert_eq!(
            admission(table_type, format),
            expected,
            "{table_type} / {format:?}"
        );
    }
}
