//! Lakekeeper file tables: generic tables of a non-tabular format listed as one row per file with
//! a presigned `FILE_URL`, which a Python scalar UDF on the cluster fetches. Each test owns its
//! namespace and virtual schema in the vended warehouse.

use super::common::e2e_harness::{
    VsProps, create_virtual_schema_with_password, declared_types, enumerated_table_names, exa_conn,
    explain_virtual_sql, has_broadcast_join_block, identifier_note_json, runtime, skipped_entries,
    table_comment, value_to_string,
};
use super::common::exasol_ws::ExaConn;
use super::common::lakekeeper::{
    LAKEKEEPER_CATALOG_URI_INTERNAL, WAREHOUSE_VENDED, catalog_uri_host,
    keycloak_client_credentials_token, lakekeeper_connection_password,
};
use super::common::lakekeeper_generic::{
    create_url_fetch_udfs, ensure_namespace, load_generic_table_vended, put_directory_marker,
    register_generic_table, write_object_under,
};
use super::common::raw_parquet::delete_fixture_prefix;
use super::common::script_output::ScriptOutput;
use super::common::seed::{SeedCatalogAuth, build_seed_catalog_with_auth, create_and_append};
use super::common::stack::CatalogConnectionPassword;
use super::setup;

use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

const CONN_FT: &str = "FT_VENDED_CREDS";
const ORACLE_SCHEMA: &str = "FT_ORACLE";
const UDF_SCHEMA: &str = "FT_UDFS";
const ODD_NAME: &str = "my scan#1 é.pdf";
/// How a URL reference in the pushdown SQL spells `ODD_NAME`.
const ODD_NAME_ENCODED: &str = "my%20scan%231%20%C3%A9.pdf";
const ODD_BODY: &str = "the bytes of the oddly named scan";
const A_PDF_SIZE: usize = 2_500_000;

/// The objects of the `docs` file table, as (relative key, bytes); `scans/` is added as a
/// zero-length directory marker.
fn docs_objects() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.pdf", vec![b'%'; A_PDF_SIZE]),
        ("scans/b.PNG", b"0123456789".to_vec()),
        ("notes/c", b"no extension".to_vec()),
        ("empty.txt", Vec::new()),
        (ODD_NAME, ODD_BODY.as_bytes().to_vec()),
        ("_tmp/d.pdf", b"hidden directory".to_vec()),
        (".keep", b"hidden file".to_vec()),
    ]
}

/// The rows the `docs` table returns, as (FILE_PATH, FILE_SIZE, CONTENT_TYPE).
const DOCS_ROWS: [(&str, usize, &str); 5] = [
    ("a.pdf", A_PDF_SIZE, "application/pdf"),
    ("empty.txt", 0, "text/plain"),
    (ODD_NAME, ODD_BODY.len(), "application/pdf"),
    ("notes/c", 12, "application/octet-stream"),
    ("scans/b.PNG", 10, "image/png"),
];

fn vended() -> CatalogConnectionPassword {
    lakekeeper_connection_password(WAREHOUSE_VENDED, true)
}

fn create_file_vs(conn: &mut ExaConn, vs: &str, namespace: &str) {
    create_virtual_schema_with_password(
        conn,
        &VsProps::new(vs, namespace)
            .with_catalog_conn_name(CONN_FT)
            .with_catalog_kind("LAKEKEEPER"),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &vended(),
    );
}

/// Registers the `docs` file table under `namespace` and writes its objects afresh.
fn docs_table(namespace: &[&str]) -> String {
    ensure_namespace(WAREHOUSE_VENDED, namespace);
    let base = register_generic_table(WAREHOUSE_VENDED, namespace, "docs", "pdf", Some("scans"));
    delete_fixture_prefix(&base);
    for (key, bytes) in docs_objects() {
        write_object_under(&base, key, bytes);
    }
    put_directory_marker(&base, "scans/");
    base
}

fn sorted_rows(conn: &mut ExaConn, sql: &str) -> Vec<Vec<String>> {
    let columns = conn.query_columns(sql);
    let height = columns.first().map_or(0, Vec::len);
    let mut rows: Vec<Vec<String>> = (0..height)
        .map(|row| {
            columns
                .iter()
                .map(|col| value_to_string(&col[row]))
                .collect()
        })
        .collect();
    rows.sort();
    rows
}

/// A native copy of the `docs` rows without `FILE_URL`, with `LAST_MODIFIED` read from the table.
fn create_oracle_copy(conn: &mut ExaConn, vs: &str) {
    let o = ORACLE_SCHEMA;
    conn.execute(&format!("CREATE SCHEMA IF NOT EXISTS {o}"));
    conn.execute(&format!(
        "CREATE OR REPLACE TABLE {o}.DOCS AS SELECT FILE_PATH, FILE_SIZE, LAST_MODIFIED, \
         CONTENT_TYPE FROM {vs}.DOCS"
    ));
    conn.execute(&format!(
        "CREATE OR REPLACE TABLE {o}.PATHS (DOC_PATH VARCHAR(100) UTF8, DOC_LABEL VARCHAR(20) UTF8)"
    ));
    conn.execute(&format!(
        "INSERT INTO {o}.PATHS VALUES ('a.pdf','report'),('scans/b.PNG','image'),\
         ('missing.pdf','gone')"
    ));
}

/// An Iceberg table in `namespace` whose rows name file paths of the `docs` table.
fn paths_iceberg_table(namespace: &str) {
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "doc_path", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(2, "doc_label", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("the paths schema builds");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("doc_path", DataType::Utf8, false),
            Field::new("doc_label", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec![
                "a.pdf",
                "scans/b.PNG",
                "missing.pdf",
            ])),
            Arc::new(StringArray::from(vec!["report", "image", "gone"])),
        ],
    )
    .expect("the paths batch builds");
    let auth = SeedCatalogAuth {
        token: Some(keycloak_client_credentials_token()),
        ..Default::default()
    };
    runtime().block_on(async {
        let catalog =
            build_seed_catalog_with_auth(&catalog_uri_host(), WAREHOUSE_VENDED, "ft-paths", auth)
                .await
                .unwrap_or_else(|e| panic!("connect to the vended warehouse: {e:#}"));
        create_and_append(&catalog, namespace, "paths", schema, [batch])
            .await
            .unwrap_or_else(|e| panic!("seed {namespace}.paths: {e:#}"));
    });
}

fn query_params(url: &str) -> HashMap<String, String> {
    reqwest::Url::parse(url)
        .unwrap_or_else(|e| panic!("FILE_URL is not a URL: {e}"))
        .query_pairs()
        .into_owned()
        .collect()
}

/// Scenario: A generic table of another format is listed as a file table
#[test]
fn file_tables_are_listed_with_fixed_columns() {
    setup();
    let mut conn = exa_conn();
    let ns = ["ft_listing"];
    docs_table(&ns);
    let empty = register_generic_table(WAREHOUSE_VENDED, &ns, "nothing", "files", None);
    delete_fixture_prefix(&empty);
    paths_iceberg_table("ft_listing");

    create_file_vs(&mut conn, "FT_LISTING", "ft_listing");

    let mut tables = enumerated_table_names(&mut conn, "FT_LISTING");
    tables.sort();
    assert_eq!(tables, ["DOCS", "NOTHING", "PATHS"]);
    assert_eq!(skipped_entries(&mut conn, "FT_LISTING"), []);
    for table in ["DOCS", "NOTHING"] {
        assert_eq!(
            declared_types(&mut conn, "FT_LISTING", table),
            [
                ("FILE_PATH", "VARCHAR(2000000)"),
                ("FILE_SIZE", "DECIMAL(18,0)"),
                ("LAST_MODIFIED", "TIMESTAMP(6)"),
                ("CONTENT_TYPE", "VARCHAR(2000000)"),
                ("FILE_URL", "VARCHAR(2000000)"),
            ]
            .map(|(name, ty)| (name.to_string(), ty.to_string())),
            "{table}"
        );
    }
    assert_eq!(
        conn.query_scalar_i64(
            "SELECT COUNT(*) FROM EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = 'FT_LISTING' \
             AND COLUMN_TABLE = 'DOCS' AND COLUMN_TYPE LIKE 'VARCHAR(2000000)%UTF8'"
        ),
        3,
        "FILE_PATH, CONTENT_TYPE, and FILE_URL are UTF8"
    );
    let not_nullable = sorted_rows(
        &mut conn,
        "SELECT DISTINCT COLUMN_NAME FROM EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = 'FT_LISTING' \
         AND COLUMN_TABLE IN ('DOCS', 'NOTHING') AND NOT COLUMN_IS_NULLABLE",
    );
    assert_eq!(
        not_nullable,
        [["FILE_SIZE"], ["LAST_MODIFIED"]],
        "an Exasol character column reads an empty string as NULL, so it is reported nullable"
    );
    assert_eq!(
        conn.query_scalar_i64("SELECT COUNT(*) FROM FT_LISTING.NOTHING"),
        0
    );
    assert_eq!(
        identifier_note_json(&mut conn, "FT_LISTING", "DOCS"),
        Some(json!({"name": "ft_listing.docs", "format": "files"}))
    );
    assert_eq!(
        table_comment(&mut conn, "FT_LISTING", "DOCS"),
        json!("scans")
    );
}

/// Scenario: A file table returns one row per file with a URL that reads it
#[test]
fn file_table_rows_carry_urls_that_read_each_file() {
    setup();
    let mut conn = exa_conn();
    docs_table(&["ft_rows"]);
    create_url_fetch_udfs(&mut conn, UDF_SCHEMA);
    create_file_vs(&mut conn, "FT_ROWS", "ft_rows");

    let rows = sorted_rows(
        &mut conn,
        &format!(
            "SELECT FILE_PATH, FILE_SIZE, CONTENT_TYPE, {UDF_SCHEMA}.FETCH_SIZE(FILE_URL), \
             TO_CHAR(LAST_MODIFIED, 'YYYY-MM-DD HH24:MI:SS') FROM FT_ROWS.DOCS"
        ),
    );
    // The objects were written seconds ago, and LAST_MODIFIED is UTC whatever the session zone.
    let now = chrono::Utc::now().naive_utc();
    for row in &rows {
        let modified = chrono::NaiveDateTime::parse_from_str(&row[4], "%Y-%m-%d %H:%M:%S")
            .unwrap_or_else(|e| panic!("LAST_MODIFIED {}: {e}", row[4]));
        let age = (now - modified).num_seconds();
        assert!((-60..600).contains(&age), "{row:?} is {age} s old");
    }
    let rows: Vec<Vec<String>> = rows.into_iter().map(|row| row[..4].to_vec()).collect();
    let expected: Vec<Vec<String>> = DOCS_ROWS
        .iter()
        .map(|(path, size, media)| {
            [*path, &size.to_string(), *media, &size.to_string()]
                .map(str::to_string)
                .to_vec()
        })
        .collect();
    assert_eq!(rows, expected);
    let text = sorted_rows(
        &mut conn,
        &format!(
            "SELECT {UDF_SCHEMA}.FETCH_TEXT(FILE_URL) FROM FT_ROWS.DOCS WHERE FILE_PATH = \
             '{ODD_NAME}'"
        ),
    );
    assert_eq!(text, [[ODD_BODY]]);
}

/// Scenario: An S3 FILE_URL expires with its vended credential
#[test]
fn s3_file_url_expires_with_vended_credential() {
    setup();
    let mut conn = exa_conn();
    let ns = ["ft_expiry"];
    docs_table(&ns);
    create_file_vs(&mut conn, "FT_EXPIRY", "ft_expiry");

    let url = sorted_rows(
        &mut conn,
        "SELECT FILE_URL FROM FT_EXPIRY.DOCS WHERE FILE_PATH = 'a.pdf'",
    )
    .remove(0)
    .remove(0);
    let vended = load_generic_table_vended(WAREHOUSE_VENDED, &ns, "docs");
    let params = query_params(&url);
    let signed_at = chrono::NaiveDateTime::parse_from_str(&params["X-Amz-Date"], "%Y%m%dT%H%M%SZ")
        .expect("X-Amz-Date is a SigV4 timestamp")
        .and_utc()
        .timestamp();
    let lifetime: i64 = params["X-Amz-Expires"].parse().expect("a lifetime");
    let expiry = vended["storage-credentials"][0]["config"]["s3.session-token-expires-at-ms"]
        .as_str()
        .expect("Lakekeeper states the vended credential's expiry")
        .parse::<i64>()
        .expect("an epoch in ms")
        / 1000;
    // Each load vends a fresh credential, so the two expiries differ by the seconds between loads.
    assert!(
        (signed_at + lifetime - expiry).abs() <= 120 && lifetime <= 604_800,
        "the URL ends at {} and the vended credential at {expiry}",
        signed_at + lifetime
    );
}

/// Scenario: A filter on a file attribute drops files before the scan
#[test]
fn file_attribute_filters_drop_files_at_plan_time() {
    setup();
    let mut conn = exa_conn();
    docs_table(&["ft_pruning"]);
    create_file_vs(&mut conn, "FT_PRUNING", "ft_pruning");
    create_oracle_copy(&mut conn, "FT_PRUNING");

    let o = ORACLE_SCHEMA;
    for (filter, files) in [
        ("FILE_PATH LIKE '%.pdf'", 2),
        ("FILE_SIZE < 11", 2),
        (
            "LAST_MODIFIED >= (SELECT MIN(LAST_MODIFIED) FROM FT_ORACLE.DOCS)",
            5,
        ),
        ("CONTENT_TYPE = 'image/png'", 1),
        ("CONTENT_TYPE = 'application/pdf' AND FILE_SIZE < 100", 1),
        ("CONTENT_TYPE = 'image/png' OR FILE_PATH = 'notes/c'", 2),
        ("NOT (CONTENT_TYPE = 'application/pdf')", 3),
    ] {
        let virtual_sql = format!(
            "SELECT FILE_PATH, FILE_SIZE, LAST_MODIFIED, CONTENT_TYPE FROM FT_PRUNING.DOCS \
             WHERE {filter}"
        );
        let oracle_sql = virtual_sql.replace("FT_PRUNING.DOCS", &format!("{o}.DOCS"));
        let got = sorted_rows(&mut conn, &virtual_sql);
        assert_eq!(got, sorted_rows(&mut conn, &oracle_sql), "{filter}");
        assert_eq!(got.len(), files, "{filter}");
        if !filter.contains("SELECT") {
            // A dropped file reaches no shard, so the pushdown lists only the kept ones.
            let pushed = explain_virtual_sql(&mut conn, &virtual_sql);
            let listed = DOCS_ROWS
                .iter()
                .filter(|(path, ..)| {
                    pushed.contains(if *path == ODD_NAME {
                        ODD_NAME_ENCODED
                    } else {
                        path
                    })
                })
                .count();
            assert_eq!(listed, files, "{filter}: {pushed}");
        }
    }
    let url_filter = "SELECT FILE_PATH FROM FT_PRUNING.DOCS WHERE FILE_URL LIKE '%a.pdf?%'";
    assert_eq!(sorted_rows(&mut conn, url_filter), [["a.pdf"]]);
}

/// The queries of every pushdown shape, as (file-table SQL, native-copy SQL).
fn shape_queries(vs: &str) -> Vec<(String, String)> {
    let o = ORACLE_SCHEMA;
    let native = |sql: &str| {
        sql.replace(&format!("{vs}.DOCS"), &format!("{o}.DOCS"))
            .replace(&format!("{vs}.PATHS"), &format!("{o}.PATHS"))
    };
    [
        format!("SELECT FILE_PATH, FILE_SIZE, LAST_MODIFIED, CONTENT_TYPE FROM {vs}.DOCS"),
        format!("SELECT FILE_PATH, FILE_SIZE FROM {vs}.DOCS ORDER BY FILE_SIZE DESC LIMIT 2"),
        format!(
            "SELECT CONTENT_TYPE, COUNT(*), SUM(FILE_SIZE) FROM {vs}.DOCS GROUP BY CONTENT_TYPE"
        ),
        format!("SELECT COUNT(DISTINCT FILE_PATH) FROM {vs}.DOCS"),
        format!(
            "SELECT d.FILE_PATH, p.DOC_LABEL FROM {vs}.DOCS d JOIN {vs}.PATHS p \
             ON d.FILE_PATH = p.DOC_PATH"
        ),
        format!(
            "SELECT d.FILE_PATH, p.DOC_LABEL FROM {vs}.PATHS p JOIN {vs}.DOCS d \
             ON p.DOC_PATH = d.FILE_PATH"
        ),
    ]
    .into_iter()
    .map(|sql| {
        let oracle = native(&sql);
        (sql, oracle)
    })
    .collect()
}

/// Scenario: A file table answers every pushdown shape as a native copy does
#[test]
fn file_table_matches_native_copy_under_every_shape() {
    setup();
    let mut conn = exa_conn();
    docs_table(&["ft_shapes"]);
    paths_iceberg_table("ft_shapes");
    create_url_fetch_udfs(&mut conn, UDF_SCHEMA);
    create_file_vs(&mut conn, "FT_SHAPES", "ft_shapes");
    create_oracle_copy(&mut conn, "FT_SHAPES");

    for (virtual_sql, oracle_sql) in shape_queries("FT_SHAPES") {
        let expected = sorted_rows(&mut conn, &oracle_sql);
        assert!(!expected.is_empty(), "{oracle_sql} returns rows");
        assert_eq!(
            sorted_rows(&mut conn, &virtual_sql),
            expected,
            "{virtual_sql}"
        );
        if virtual_sql.contains(" JOIN ") {
            let pushed = explain_virtual_sql(&mut conn, &virtual_sql);
            assert!(
                !has_broadcast_join_block(&pushed),
                "{virtual_sql}: {pushed}"
            );
        }
    }
    let fetched = sorted_rows(
        &mut conn,
        &format!(
            "SELECT FILE_SIZE = {UDF_SCHEMA}.FETCH_SIZE(FILE_URL), COUNT(*) FROM FT_SHAPES.DOCS \
             GROUP BY 1"
        ),
    );
    assert_eq!(fetched, [["true", "5"]]);
}

/// Scenario: FILE_URL and the pushdown SQL never expose a signing secret
/// Scenario: No credential appears in the generated SQL for any query shape
#[test]
fn file_url_and_pushdown_sql_hold_no_secret() {
    setup();
    let mut conn = exa_conn();
    let ns = ["ft_secrets"];
    docs_table(&ns);
    paths_iceberg_table("ft_secrets");
    super::common::script_output::create_debug_adapter_schema(&mut conn, "FT_DEBUG");
    let scan = sorted_rows(
        &mut conn,
        "SELECT SCRIPT_TEXT FROM EXA_ALL_SCRIPTS WHERE SCRIPT_SCHEMA = 'FT_DEBUG' \
         AND SCRIPT_NAME = 'LAKEHOUSE_SCAN'",
    )
    .remove(0)
    .remove(0);
    conn.execute(&scan.replacen("CREATE ", "CREATE OR REPLACE ", 1).replacen(
        "%udf_object",
        "%udf_debug_level debug\n%udf_object",
        1,
    ));
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new("FT_SECRETS", "ft_secrets")
            .with_catalog_conn_name(CONN_FT)
            .with_catalog_kind("LAKEKEEPER")
            .with_adapter_schema("FT_DEBUG"),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &vended(),
    );
    let output = ScriptOutput::since_now();
    output.attach(&mut conn);
    let urls = sorted_rows(&mut conn, "SELECT FILE_URL FROM FT_SECRETS.DOCS");
    output.wait_for_lines("LHTELEM", 1);
    // The credential the scan signed with; each load vends a fresh one, so no other load knows it.
    let signed = query_params(&urls[0][0]);
    let token = signed["X-Amz-Security-Token"].clone();
    let access_key = signed["X-Amz-Credential"]
        .split('/')
        .next()
        .expect("a SigV4 credential scope")
        .to_string();
    for url in urls.iter().map(|row| &row[0]) {
        let params = query_params(url);
        let mut names: Vec<&str> = params.keys().map(String::as_str).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "X-Amz-Algorithm",
                "X-Amz-Credential",
                "X-Amz-Date",
                "X-Amz-Expires",
                "X-Amz-Security-Token",
                "X-Amz-Signature",
                "X-Amz-SignedHeaders",
            ],
            "the URL carries what SigV4 query authentication needs and no secret key"
        );
    }
    let debug = output.lines("").join("\n");
    for (what, value) in [
        ("a FILE_URL", "X-Amz-Signature"),
        ("the session token", token.as_str()),
        ("the access key", access_key.as_str()),
    ] {
        assert!(
            !debug.contains(value),
            "the scan's debug output holds {what}"
        );
    }

    for (sql, _) in shape_queries("FT_SECRETS") {
        let pushed = explain_virtual_sql(&mut conn, &sql);
        for value in ["X-Amz-", "Signature", &token, &access_key] {
            assert!(
                !pushed.contains(value),
                "{sql}: the pushdown SQL holds {value}"
            );
        }
    }
}
