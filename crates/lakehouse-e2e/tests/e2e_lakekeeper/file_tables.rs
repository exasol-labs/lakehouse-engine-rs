//! Lakekeeper file tables: generic tables of a non-tabular format listed as one row per file with
//! a presigned `FILE_URL`, which a Python scalar UDF on the cluster fetches. The tests share one
//! namespace in the vended warehouse, its virtual schema, and a native copy of its rows.

use super::common::e2e_harness::{
    VsProps, case_failures, create_virtual_schema_with_password, declared_types,
    enumerated_table_names, exa_conn, explain_virtual_sql, has_broadcast_join_block,
    identifier_note_json, runtime, skipped_entries, sorted_rows, table_comment,
};
use super::common::exasol_ws::ExaConn;
use super::common::lakekeeper::{
    LAKEKEEPER_CATALOG_URI_INTERNAL, WAREHOUSE_VENDED, catalog_uri_host,
    keycloak_client_credentials_token, lakekeeper_connection_password,
};
use super::common::lakekeeper_generic::{
    create_url_fetch_udfs, drop_generic_table, ensure_namespace, put_directory_marker,
    register_generic_table, write_object_under,
};
use super::common::raw_parquet::delete_fixture_prefix;
use super::common::script_output::{ScriptOutput, create_debug_adapter_schema};
use super::common::seed::{SeedCatalogAuth, build_seed_catalog_with_auth, create_and_append};
use super::common::timestamp_precision::expected_timestamp_precision;
use super::setup;

use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

const NAMESPACE: &str = "ft_docs";
const VS: &str = "FT_DOCS";
const ORACLE: &str = "FT_ORACLE";
const UDF_SCHEMA: &str = "FT_UDFS";
const ODD_NAME: &str = "my scan#1 é.pdf";
/// How a URL reference in the pushdown SQL spells `ODD_NAME`.
const ODD_NAME_ENCODED: &str = "my%20scan%231%20%C3%A9.pdf";
const ODD_BODY: &str = "the bytes of the oddly named scan";
const A_PDF_SIZE: usize = 2_500_000;

/// The rows the `docs` table returns, as (FILE_PATH, FILE_SIZE, CONTENT_TYPE).
const DOCS_ROWS: [(&str, usize, &str); 4] = [
    ("a.pdf", A_PDF_SIZE, "application/pdf"),
    (ODD_NAME, ODD_BODY.len(), "application/pdf"),
    ("notes/c", 12, "application/octet-stream"),
    ("scans/b.PNG", 10, "image/png"),
];

fn create_file_vs(conn: &mut ExaConn, vs: &str, adapter_schema: Option<&str>) {
    let mut props = VsProps::new(vs, NAMESPACE)
        .with_catalog_conn_name("FT_VENDED_CREDS")
        .with_catalog_kind("LAKEKEEPER");
    if let Some(schema) = adapter_schema {
        props = props.with_adapter_schema(schema);
    }
    let password = lakekeeper_connection_password(WAREHOUSE_VENDED, true);
    create_virtual_schema_with_password(conn, &props, LAKEKEEPER_CATALOG_URI_INTERNAL, &password);
}

/// Provisions, once, the namespace with the `docs` file table, the empty file table `nothing`,
/// and the Iceberg table `paths`; the virtual schema `VS` over it; and in `ORACLE` a native copy
/// of `docs` without `FILE_URL` and of `paths`.
fn docs_fixture() -> ExaConn {
    static DONE: OnceLock<()> = OnceLock::new();
    setup();
    let mut conn = exa_conn();
    DONE.get_or_init(|| {
        ensure_namespace(WAREHOUSE_VENDED, &[NAMESPACE]);
        drop_generic_table(WAREHOUSE_VENDED, &[NAMESPACE], "docs");
        let base =
            register_generic_table(WAREHOUSE_VENDED, &[NAMESPACE], "docs", "pdf", Some("scans"));
        delete_fixture_prefix(&base);
        for (key, bytes) in [
            ("a.pdf", vec![b'%'; A_PDF_SIZE]),
            ("scans/b.PNG", b"0123456789".to_vec()),
            ("notes/c", b"no extension".to_vec()),
            ("empty.txt", Vec::new()),
            (ODD_NAME, ODD_BODY.as_bytes().to_vec()),
            ("_tmp/d.pdf", b"hidden directory".to_vec()),
            (".keep", b"hidden file".to_vec()),
        ] {
            write_object_under(&base, key, bytes);
        }
        put_directory_marker(&base, "scans/");
        let empty =
            register_generic_table(WAREHOUSE_VENDED, &[NAMESPACE], "nothing", "files", None);
        delete_fixture_prefix(&empty);
        paths_iceberg_table();
        create_file_vs(&mut conn, VS, None);
        conn.execute(&format!("CREATE SCHEMA IF NOT EXISTS {ORACLE}"));
        conn.execute(&format!(
            "CREATE OR REPLACE TABLE {ORACLE}.DOCS AS SELECT FILE_PATH, FILE_SIZE, \
             LAST_MODIFIED, CONTENT_TYPE FROM {VS}.DOCS"
        ));
        conn.execute(&format!(
            "CREATE OR REPLACE TABLE {ORACLE}.PATHS AS SELECT * FROM {VS}.PATHS"
        ));
    });
    conn
}

/// An Iceberg table whose rows name file paths of the `docs` table, one of them missing.
fn paths_iceberg_table() {
    let string = |id, name| NestedField::required(id, name, Type::Primitive(PrimitiveType::String));
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            string(1, "doc_path").into(),
            string(2, "doc_label").into(),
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
        create_and_append(&catalog, NAMESPACE, "paths", schema, [batch])
            .await
            .unwrap_or_else(|e| panic!("seed {NAMESPACE}.paths: {e:#}"));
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
    let mut conn = docs_fixture();

    let mut tables = enumerated_table_names(&mut conn, VS);
    tables.sort();
    assert_eq!(tables, ["DOCS", "NOTHING", "PATHS"]);
    assert_eq!(skipped_entries(&mut conn, VS), []);
    let timestamp = expected_timestamp_precision(&mut conn).declared_column_type;
    for table in ["DOCS", "NOTHING"] {
        assert_eq!(
            declared_types(&mut conn, VS, table),
            [
                ("FILE_PATH", "VARCHAR(2000000)"),
                ("FILE_SIZE", "DECIMAL(18,0)"),
                ("LAST_MODIFIED", timestamp),
                ("CONTENT_TYPE", "VARCHAR(2000000)"),
                ("FILE_URL", "VARCHAR(2000000)"),
            ]
            .map(|(name, ty)| (name.to_string(), ty.to_string())),
            "{table}"
        );
    }
    let mut columns = |condition: &str| {
        sorted_rows(
            &mut conn,
            &format!(
                "SELECT DISTINCT COLUMN_NAME FROM EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = '{VS}' \
                 AND COLUMN_TABLE IN ('DOCS', 'NOTHING') AND {condition}"
            ),
        )
    };
    assert_eq!(
        columns("COLUMN_TYPE LIKE 'VARCHAR(2000000)%UTF8'"),
        [["CONTENT_TYPE"], ["FILE_PATH"], ["FILE_URL"]]
    );
    assert_eq!(
        columns("NOT COLUMN_IS_NULLABLE"),
        [["FILE_SIZE"], ["LAST_MODIFIED"]],
        "an Exasol character column reads an empty string as NULL, so it is reported nullable"
    );
    assert_eq!(
        conn.query_scalar_i64(&format!("SELECT COUNT(*) FROM {VS}.NOTHING")),
        0
    );
    assert_eq!(
        identifier_note_json(&mut conn, VS, "DOCS"),
        Some(json!({"name": "ft_docs.docs", "format": "files"}))
    );
    assert_eq!(table_comment(&mut conn, VS, "DOCS"), json!("scans"));
}

/// The queries of every pushdown shape, as (file-table SQL, native-copy SQL).
fn shape_queries(vs: &str) -> Vec<(String, String)> {
    [
        "SELECT FILE_PATH, FILE_SIZE, LAST_MODIFIED, CONTENT_TYPE FROM {vs}.DOCS",
        "SELECT FILE_PATH, FILE_SIZE FROM {vs}.DOCS ORDER BY FILE_SIZE DESC LIMIT 2",
        "SELECT CONTENT_TYPE, COUNT(*), SUM(FILE_SIZE) FROM {vs}.DOCS GROUP BY CONTENT_TYPE",
        "SELECT COUNT(DISTINCT FILE_PATH) FROM {vs}.DOCS",
        "SELECT d.FILE_PATH, p.DOC_LABEL FROM {vs}.DOCS d JOIN {vs}.PATHS p \
         ON d.FILE_PATH = p.DOC_PATH",
        "SELECT d.FILE_PATH, p.DOC_LABEL FROM {vs}.PATHS p JOIN {vs}.DOCS d \
         ON p.DOC_PATH = d.FILE_PATH",
    ]
    .map(|sql| (sql.replace("{vs}", vs), sql.replace("{vs}", ORACLE)))
    .into()
}

/// Scenario: A file table returns one row per file with a URL that reads it
/// Scenario: A file table answers every pushdown shape as a native copy does
#[test]
fn file_table_rows_read_each_file_and_match_the_native_copy_under_every_shape() {
    let mut conn = docs_fixture();
    create_url_fetch_udfs(&mut conn, UDF_SCHEMA);

    let rows = sorted_rows(
        &mut conn,
        &format!(
            "SELECT FILE_PATH, FILE_SIZE, CONTENT_TYPE, {UDF_SCHEMA}.FETCH_SIZE(FILE_URL), \
             TO_CHAR(LAST_MODIFIED, 'YYYY-MM-DD HH24:MI:SS') FROM {VS}.DOCS"
        ),
    );
    // The fixture wrote the objects minutes ago at most; LAST_MODIFIED is UTC whatever the
    // session zone, so an hour's offset falls outside the window.
    let now = chrono::Utc::now().naive_utc();
    for row in &rows {
        let modified = chrono::NaiveDateTime::parse_from_str(&row[4], "%Y-%m-%d %H:%M:%S")
            .unwrap_or_else(|e| panic!("LAST_MODIFIED {}: {e}", row[4]));
        let age = (now - modified).num_seconds();
        assert!((-60..1800).contains(&age), "{row:?} is {age} s old");
    }
    let rows: Vec<Vec<String>> = rows.into_iter().map(|row| row[..4].to_vec()).collect();
    let expected: Vec<Vec<String>> = DOCS_ROWS
        .iter()
        .map(|(path, size, media)| {
            vec![
                path.to_string(),
                size.to_string(),
                media.to_string(),
                size.to_string(),
            ]
        })
        .collect();
    assert_eq!(rows, expected);
    let text = sorted_rows(
        &mut conn,
        &format!(
            "SELECT {UDF_SCHEMA}.FETCH_TEXT(FILE_URL) FROM {VS}.DOCS WHERE FILE_PATH = '{ODD_NAME}'"
        ),
    );
    assert_eq!(text, [[ODD_BODY]]);

    let failures = case_failures(
        &shape_queries(VS),
        exa_conn,
        |conn, (virtual_sql, oracle_sql)| {
            let mut failures = Vec::new();
            let expected = sorted_rows(conn, oracle_sql);
            if expected.is_empty() {
                failures.push(format!("{oracle_sql} returns no rows"));
            }
            let got = sorted_rows(conn, virtual_sql);
            if got != expected {
                failures.push(format!("{virtual_sql}: got {got:?}, expected {expected:?}"));
            }
            let pushed = explain_virtual_sql(conn, virtual_sql);
            if virtual_sql.contains(" JOIN ") && has_broadcast_join_block(&pushed) {
                failures.push(format!("{virtual_sql} broadcasts a file table: {pushed}"));
            }
            failures
        },
    );
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Scenario: A filter on a file attribute drops files before the scan
#[test]
fn file_attribute_filters_drop_files_at_plan_time() {
    let mut conn = docs_fixture();

    let cases = [
        ("FILE_PATH LIKE '%.pdf'", 2),
        ("FILE_SIZE < 11", 1),
        (
            "LAST_MODIFIED >= (SELECT MIN(LAST_MODIFIED) FROM FT_ORACLE.DOCS)",
            4,
        ),
        ("CONTENT_TYPE = 'image/png'", 1),
        ("CONTENT_TYPE = 'application/pdf' AND FILE_SIZE < 100", 1),
        ("CONTENT_TYPE = 'image/png' OR FILE_PATH = 'notes/c'", 2),
        ("NOT (CONTENT_TYPE = 'application/pdf')", 2),
    ];
    let failures = case_failures(&cases, exa_conn, |conn, &(filter, files)| {
        let mut failures = Vec::new();
        let virtual_sql = format!(
            "SELECT FILE_PATH, FILE_SIZE, LAST_MODIFIED, CONTENT_TYPE FROM {VS}.DOCS WHERE {filter}"
        );
        let oracle_sql = virtual_sql.replace(&format!("{VS}.DOCS"), &format!("{ORACLE}.DOCS"));
        let got = sorted_rows(conn, &virtual_sql);
        let expected = sorted_rows(conn, &oracle_sql);
        if got != expected || got.len() != files {
            failures.push(format!(
                "{filter}: got {got:?}, expected {files} rows {expected:?}"
            ));
        }
        if !filter.contains("SELECT") {
            // A dropped file reaches no shard, so the pushdown lists only the kept ones.
            let pushed = explain_virtual_sql(conn, &virtual_sql);
            let listed = DOCS_ROWS
                .iter()
                .map(|(path, ..)| {
                    if *path == ODD_NAME {
                        ODD_NAME_ENCODED
                    } else {
                        *path
                    }
                })
                .filter(|path| pushed.contains(path))
                .count();
            if listed != files {
                failures.push(format!(
                    "{filter}: the pushdown lists {listed} files: {pushed}"
                ));
            }
        }
        failures
    });
    assert!(failures.is_empty(), "{failures:#?}");
    let url_filter = format!("SELECT FILE_PATH FROM {VS}.DOCS WHERE FILE_URL LIKE '%a.pdf?%'");
    assert_eq!(sorted_rows(&mut conn, &url_filter), [["a.pdf"]]);
}

/// Scenario: An S3 FILE_URL is signed for one hour
/// Scenario: FILE_URL and the pushdown SQL never expose a signing secret
/// Scenario: No credential appears in the generated SQL for any query shape
#[test]
fn file_url_is_signed_for_one_hour_and_no_secret_leaves_it() {
    let mut conn = docs_fixture();
    create_debug_adapter_schema(&mut conn, "FT_DEBUG");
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
    create_file_vs(&mut conn, "FT_SECRETS", Some("FT_DEBUG"));
    let output = ScriptOutput::since_now();
    output.attach(&mut conn);
    let urls = sorted_rows(&mut conn, "SELECT FILE_URL FROM FT_SECRETS.DOCS");
    output.wait_for_lines("LHTELEM", 1);

    assert_eq!(urls.len(), DOCS_ROWS.len());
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
        assert_eq!(params["X-Amz-Expires"], "3600");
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
        ("the session token", &token),
        ("the access key", &access_key),
    ] {
        assert!(
            !debug.contains(value),
            "the scan's debug output holds {what}"
        );
    }
    for (sql, _) in shape_queries("FT_SECRETS") {
        let pushed = explain_virtual_sql(&mut conn, &sql);
        for (what, value) in [
            ("a FILE_URL", "X-Amz-"),
            ("a signature", "Signature"),
            ("the session token", &token),
            ("the access key", &access_key),
        ] {
            assert!(
                !pushed.contains(value),
                "{sql}: the pushdown SQL holds {what}"
            );
        }
    }
}
