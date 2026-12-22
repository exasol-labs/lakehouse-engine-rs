//! Lakekeeper generic tables under `CATALOG_KIND = 'LAKEKEEPER'`: listing, skips, scans of
//! Delta and Parquet generic tables against native oracle tables, refusals, and the permission
//! check. Each test owns its namespace and virtual schema in the vended warehouse.

use super::common::e2e_harness::{
    VsProps, assert_query_fails, create_virtual_schema_with_password, enumerated_table_names,
    error_text, exa_conn, schema_notes, skipped_entries, sorted_rows, table_comment,
    try_create_virtual_schema_with_password, value_to_string,
};
use super::common::exasol_ws::ExaConn;
use super::common::lakekeeper::{
    WAREHOUSE_VENDED, http_client, keycloak_client_credentials_token,
    lakekeeper_connection_password, management_base,
};
use super::common::lakekeeper_authz::warehouse_id_by_name;
use super::common::lakekeeper_generic::{
    drop_generic_table, ensure_namespace, register_generic_table, register_generic_table_at,
    upload_vendored_data_files, upload_vendored_delta, vendored_file, write_object_under,
    write_parquet_under,
};
use super::common::raw_parquet::delete_fixture_object;
use super::common::seed::{E2E_DIM_TABLE, E2E_NAMESPACE, E2E_TABLE, SEED_TOTAL_ROWS};
use super::common::stack::{CatalogConnectionPassword, build_create_connection_sql};
use super::{
    ALLOWED_USER, DENIED_USER, LAKEKEEPER_CATALOG_URI_INTERNAL, PERMISSION_TEMPLATE,
    assert_refused, connect_as, create_proxy_virtual_schema, mapped_principal, permission_setup,
    proxy_catalog_uri, setup,
};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use serde_json::json;
use std::sync::Arc;

const FIRST_COMMIT: &str = "_delta_log/00000000000000000000.json";
const ORACLE_SCHEMA: &str = "GT_ORACLE";
const CONN_GT_VENDED: &str = "GT_VENDED_CREDS";
const CONN_GT_STATIC: &str = "GT_STATIC_CREDS";

fn vended() -> CatalogConnectionPassword {
    lakekeeper_connection_password(WAREHOUSE_VENDED, true)
}

/// A `LAKEKEEPER` virtual schema over `namespace` of the vended warehouse.
fn lakekeeper_props<'a>(vs: &'a str, namespace: &'a str) -> VsProps<'a> {
    VsProps::new(vs, namespace)
        .with_catalog_conn_name(CONN_GT_VENDED)
        .with_catalog_kind("LAKEKEEPER")
}

fn create_lakekeeper_vs(conn: &mut ExaConn, vs: &str, namespace: &str) {
    create_virtual_schema_with_password(
        conn,
        &lakekeeper_props(vs, namespace),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &vended(),
    );
}

#[track_caller]
fn assert_same_rows(conn: &mut ExaConn, virtual_sql: &str, oracle_sql: &str) {
    let got = sorted_rows(conn, virtual_sql);
    let expected = sorted_rows(conn, oracle_sql);
    assert!(
        !expected.is_empty(),
        "the oracle query returns rows: {oracle_sql}"
    );
    assert_eq!(
        got, expected,
        "{virtual_sql} must return the rows of {oracle_sql}"
    );
}

/// Native tables holding the rows the vendored Delta tables hold at their current version.
fn create_oracle_tables(conn: &mut ExaConn) {
    let o = ORACLE_SCHEMA;
    for sql in [
        format!("CREATE SCHEMA IF NOT EXISTS {o}"),
        format!("CREATE OR REPLACE TABLE {o}.DV (\"VALUE\" BIGINT)"),
        format!("INSERT INTO {o}.DV VALUES (1),(2),(3),(4),(5),(6),(7),(8)"),
        format!("CREATE OR REPLACE TABLE {o}.PARTITIONED (LETTER VARCHAR(10), \"NUMBER\" BIGINT)"),
        format!(
            "INSERT INTO {o}.PARTITIONED VALUES ('a',1),('b',2),('c',3),('a',4),('e',5),(NULL,6)"
        ),
        format!(
            "CREATE OR REPLACE TABLE {o}.HIVE (REGION VARCHAR(10), \"YEAR\" VARCHAR(10), \
             ID BIGINT, NAME VARCHAR(20))"
        ),
        format!(
            "INSERT INTO {o}.HIVE VALUES ('eu','2024',1,'one'),('eu','2025',2,'two'),\
             ('us','2024',3,'three'),('us','2024',4,'four')"
        ),
    ] {
        conn.execute(&sql);
    }
}

fn id_name_batch(ids: &[i64], names: &[&str]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .expect("a two-column batch")
}

/// The Hive-partitioned Parquet directory of the oracle's `HIVE` table.
fn write_hive_directory(base: &str) {
    for (path, ids, names) in [
        ("region=eu/year=2024/part-0.parquet", &[1][..], &["one"][..]),
        ("region=eu/year=2025/part-0.parquet", &[2], &["two"]),
        (
            "region=us/year=2024/part-0.parquet",
            &[3, 4],
            &["three", "four"],
        ),
    ] {
        write_parquet_under(base, path, &id_name_batch(ids, names));
    }
}

/// Registers a Delta generic table holding the vendored `fixture`; returns its base location.
pub(super) fn delta_generic(
    namespace: &[&str],
    name: &str,
    fixture: &str,
    doc: Option<&str>,
) -> String {
    let base = register_generic_table(WAREHOUSE_VENDED, namespace, name, "delta", doc);
    upload_vendored_delta(fixture, &base);
    base
}

/// Scenario: The Iceberg REST kind sends no generic-table request
#[test]
fn iceberg_rest_kind_lists_iceberg_tables_only() {
    setup();
    let mut conn = exa_conn();
    let ns = [E2E_NAMESPACE, "gt_iceberg_rest"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "hidden", "basic_partitioned", None);
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new("GT_ICEBERG_REST", E2E_NAMESPACE).with_catalog_conn_name(CONN_GT_VENDED),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &vended(),
    );

    let tables = enumerated_table_names(&mut conn, "GT_ICEBERG_REST");
    assert!(tables.contains(&E2E_TABLE.to_uppercase()), "{tables:?}");
    assert!(
        !tables.iter().any(|t| t.starts_with("GT_")),
        "the Iceberg REST kind lists no generic table: {tables:?}"
    );
    assert!(skipped_entries(&mut conn, "GT_ICEBERG_REST").is_empty());
}

/// Scenario: CATALOG_KIND naming Lakekeeper resolves the Lakekeeper kind
/// Scenario: Schema-level adapterNotes hold only the skipped tables and the catalog prefix
/// Scenario: The Iceberg REST catalog prefix is recorded at schema level
#[test]
fn lakekeeper_kind_lists_iceberg_and_generic_tables() {
    setup();
    let mut conn = exa_conn();
    let ns = [E2E_NAMESPACE, "gt_kind"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "sales", "basic_partitioned", None);
    let events = E2E_TABLE.to_uppercase();
    let include = format!("{events},GT_KIND__SALES");
    create_virtual_schema_with_password(
        &mut conn,
        &lakekeeper_props("GT_KIND", E2E_NAMESPACE).with_property("TABLE_INCLUDE", &include),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &vended(),
    );

    let mut tables = enumerated_table_names(&mut conn, "GT_KIND");
    tables.sort();
    assert_eq!(tables, [events.clone(), "GT_KIND__SALES".to_string()]);
    assert_eq!(
        conn.query_scalar_i64(&format!("SELECT COUNT(*) FROM GT_KIND.{events}")),
        SEED_TOTAL_ROWS as i64
    );
    assert_eq!(
        conn.query_scalar_i64("SELECT COUNT(*) FROM GT_KIND.GT_KIND__SALES"),
        6
    );

    let notes = schema_notes(&mut conn, "GT_KIND");
    assert!(
        notes
            .get("CATALOG_PREFIX")
            .and_then(|p| p.as_str())
            .is_some_and(|p| !p.is_empty()),
        "the Lakekeeper kind records CATALOG_PREFIX: {notes:?}"
    );
    let keys: Vec<&String> = notes.keys().collect();
    assert_eq!(keys, ["CATALOG_PREFIX", "SKIPPED_TABLES"], "{notes:?}");
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[test]
fn generic_tables_are_listed_with_columns_from_their_files() {
    setup();
    let mut conn = exa_conn();
    let ns = ["gt_listing"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    ensure_namespace(WAREHOUSE_VENDED, &["gt_listing", "child"]);
    delta_generic(&ns, "partitioned", "basic_partitioned", None);
    delta_generic(&ns, "name_mapped", "cdf-column-mapping-name-mode", None);
    let child = register_generic_table(
        WAREHOUSE_VENDED,
        &["gt_listing", "child"],
        "dv",
        "delta",
        None,
    );
    upload_vendored_delta("table-with-dv-small", &child);
    let hive = register_generic_table(WAREHOUSE_VENDED, &ns, "hive", "parquet", None);
    write_hive_directory(&hive);

    create_lakekeeper_vs(&mut conn, "GT_LISTING", "gt_listing");

    let mut tables = enumerated_table_names(&mut conn, "GT_LISTING");
    tables.sort();
    assert_eq!(tables, ["CHILD__DV", "HIVE", "NAME_MAPPED", "PARTITIONED"]);

    let columns = sorted_rows(
        &mut conn,
        "SELECT COLUMN_TABLE, COLUMN_NAME FROM SYS.EXA_ALL_COLUMNS \
         WHERE COLUMN_SCHEMA = 'GT_LISTING'",
    );
    for (table, column) in [
        ("PARTITIONED", "LETTER"),
        ("PARTITIONED", "NUMBER"),
        ("PARTITIONED", "A_FLOAT"),
        ("NAME_MAPPED", "ID"),
        ("NAME_MAPPED", "NAME"),
        ("HIVE", "REGION"),
        ("HIVE", "YEAR"),
        ("HIVE", "ID"),
        ("HIVE", "NAME"),
        ("CHILD__DV", "VALUE"),
    ] {
        let expected = vec![table.to_string(), column.to_string()];
        assert!(columns.contains(&expected), "{expected:?} in {columns:?}");
    }

    let notes = sorted_rows(
        &mut conn,
        "SELECT TABLE_NAME, ADAPTER_NOTES FROM SYS.EXA_ALL_VIRTUAL_TABLES \
         WHERE TABLE_SCHEMA = 'GT_LISTING'",
    );
    for (table, note) in [
        (
            "CHILD__DV",
            r#"{"format":"delta","name":"gt_listing.child.dv"}"#,
        ),
        ("HIVE", r#"{"format":"parquet","name":"gt_listing.hive"}"#),
        (
            "PARTITIONED",
            r#"{"format":"delta","name":"gt_listing.partitioned"}"#,
        ),
    ] {
        assert!(
            notes.contains(&vec![table.to_string(), note.to_string()]),
            "{table} carries {note}: {notes:?}"
        );
    }
    assert!(skipped_entries(&mut conn, "GT_LISTING").is_empty());
}

/// Scenario: A generic table the adapter does not support is skipped with its reason
/// Scenario: Every skipped table is recorded with its reason under every catalog kind
#[test]
fn unsupported_generic_tables_are_skipped_with_reasons() {
    setup();
    let mut conn = exa_conn();
    let ns = ["gt_skips"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "readable", "basic_partitioned", None);
    register_generic_table(WAREHOUSE_VENDED, &ns, "lance_t", "lance", None);
    register_generic_table(WAREHOUSE_VENDED, &ns, "ice_t", "iceberg", None);
    register_generic_table(WAREHOUSE_VENDED, &ns, "empty_parquet", "parquet", None);
    let future = delta_generic(&ns, "future_feature", "basic_partitioned", None);
    let gated = vendored_file("basic_partitioned", FIRST_COMMIT).replace(
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["futureFeature"],"writerFeatures":["futureFeature"]}}"#,
    );
    assert!(
        gated.contains("futureFeature"),
        "the fixture's protocol line was replaced"
    );
    write_object_under(&future, FIRST_COMMIT, gated);

    create_lakekeeper_vs(&mut conn, "GT_SKIPS", "gt_skips");

    let mut tables = enumerated_table_names(&mut conn, "GT_SKIPS");
    tables.sort();
    assert_eq!(
        tables,
        ["LANCE_T", "READABLE"],
        "a lance table is a file table"
    );
    let mut skipped = skipped_entries(&mut conn, "GT_SKIPS");
    skipped.sort();
    let names: Vec<&str> = skipped.iter().map(|(t, _)| t.as_str()).collect();
    assert_eq!(
        names,
        [
            "gt_skips.empty_parquet",
            "gt_skips.future_feature",
            "gt_skips.ice_t"
        ],
        "{skipped:?}"
    );
    assert_eq!(skipped[0].1, "holds no data file", "{skipped:?}");
    assert!(
        skipped[1].1.starts_with("unsupported Delta table: ")
            && skipped[1].1.contains("futureFeature"),
        "{skipped:?}"
    );
    assert_eq!(
        skipped[2].1,
        "generic table format 'iceberg' is not readable as a generic table; register it as an \
         Iceberg table"
    );
}

/// Scenario: A generic table that cannot be read fails the request
/// Scenario: A table that cannot be read fails the request under every catalog kind
#[test]
fn an_unreadable_generic_table_fails_the_request_until_it_is_excluded() {
    create_proxy_virtual_schema();
    let mut conn = exa_conn();
    // `scripts/proxy/filter` answers 403 to this table's load and to every storage request
    // under `gt_fail_storage_root`.
    let load_ns = ["gt_fail_load"];
    ensure_namespace(WAREHOUSE_VENDED, &load_ns);
    delta_generic(&load_ns, "forbidden", "basic_partitioned", None);
    delta_generic(&load_ns, "readable", "basic_partitioned", None);
    let files = register_generic_table(WAREHOUSE_VENDED, &load_ns, "files_t", "pdf", None);
    write_object_under(&files, "a.pdf", "a file");
    let no_log = register_generic_table(WAREHOUSE_VENDED, &load_ns, "no_log", "delta", None);
    write_object_under(&no_log, "README.txt", "not a delta table");
    let corrupt = delta_generic(&load_ns, "corrupt_log", "basic_partitioned", None);
    write_object_under(&corrupt, FIRST_COMMIT, "not a Delta log");
    let files_ns = ["gt_fail_files"];
    ensure_namespace(WAREHOUSE_VENDED, &files_ns);
    register_generic_table_at(
        WAREHOUSE_VENDED,
        &files_ns,
        "unreachable_files",
        "pdf",
        "s3://warehouse/lakehouse_vended/gt_fail_storage_root_files",
    );
    let storage_ns = ["gt_fail_storage"];
    ensure_namespace(WAREHOUSE_VENDED, &storage_ns);
    let root = register_generic_table_at(
        WAREHOUSE_VENDED,
        &storage_ns,
        "unreachable",
        "delta",
        "s3://warehouse/lakehouse_vended/gt_fail_storage_root",
    );
    upload_vendored_delta("basic_partitioned", &root);
    let props = |vs, namespace| {
        VsProps::new(vs, namespace)
            .proxied("GT_PROXY_CREDS")
            .with_catalog_kind("LAKEKEEPER")
    };

    for (table, cause) in [
        ("FORBIDDEN", "403"),
        ("NO_LOG", "no_log"),
        ("CORRUPT_LOG", "corrupt_log"),
    ] {
        let resp = try_create_virtual_schema_with_password(
            &mut conn,
            &props("GT_FAIL_LOAD", "gt_fail_load").with_property("TABLE_INCLUDE", table),
            &proxy_catalog_uri(),
            &vended().via_proxy(),
        );
        let message = error_text(&resp, table);
        let named = format!("table '{table}' cannot be read");
        for part in [named.as_str(), cause, "TABLE_EXCLUDE"] {
            assert!(message.contains(part), "must name {part}: {message}");
        }
        assert!(!message.contains("eyJ"), "leaks a token: {message}");
    }

    create_virtual_schema_with_password(
        &mut conn,
        &props("GT_FAIL_LOAD", "gt_fail_load")
            .with_property("TABLE_EXCLUDE", "FORBIDDEN,NO_LOG,CORRUPT_LOG"),
        &proxy_catalog_uri(),
        &vended().via_proxy(),
    );
    let mut tables = enumerated_table_names(&mut conn, "GT_FAIL_LOAD");
    tables.sort();
    assert_eq!(tables, ["FILES_T", "READABLE"]);
    assert!(skipped_entries(&mut conn, "GT_FAIL_LOAD").is_empty());

    let resp = try_create_virtual_schema_with_password(
        &mut conn,
        &props("GT_FAIL_STORAGE", "gt_fail_storage"),
        &proxy_catalog_uri(),
        &vended().via_proxy(),
    );
    let message = error_text(&resp, "CREATE VIRTUAL SCHEMA GT_FAIL_STORAGE");
    for part in ["gt_fail_storage.unreachable", "gt_fail_storage_root"] {
        assert!(message.contains(part), "must name {part}: {message}");
    }
    assert!(!message.contains("eyJ"), "leaks a token: {message}");

    // A file table declares fixed columns without touching storage, so its listing fails the query.
    create_virtual_schema_with_password(
        &mut conn,
        &props("GT_FAIL_FILES", "gt_fail_files"),
        &proxy_catalog_uri(),
        &vended().via_proxy(),
    );
    let sql = "SELECT * FROM GT_FAIL_FILES.UNREACHABLE_FILES";
    let message = error_text(&conn.try_execute(sql), sql);
    for part in ["gt_fail_files.unreachable_files", "gt_fail_storage_root"] {
        assert!(message.contains(part), "must name {part}: {message}");
    }
    assert!(!message.contains("eyJ"), "leaks a token: {message}");
}

/// Scenario: A Delta generic table returns the rows of its current version under every pushdown shape
/// Scenario: A Delta table returns the rows of its current version
/// Scenario: A Unity Catalog or Glue table is planned by the format its catalog reports
#[test]
fn delta_generic_table_matches_native_rows_under_every_shape() {
    setup();
    let mut conn = exa_conn();
    create_oracle_tables(&mut conn);
    let ns = [E2E_NAMESPACE, "gt_delta"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "dv", "table-with-dv-small", None);
    delta_generic(&ns, "partitioned", "basic_partitioned", None);
    delta_generic(&ns, "cm", "cdf-column-mapping-name-mode", None);
    let dim = E2E_DIM_TABLE.to_uppercase();
    let include = format!("GT_DELTA__*,{dim}");
    create_virtual_schema_with_password(
        &mut conn,
        &lakekeeper_props("GT_DELTA", E2E_NAMESPACE).with_property("TABLE_INCLUDE", &include),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &vended(),
    );

    let o = ORACLE_SCHEMA;
    for (virtual_sql, oracle_sql) in [
        (
            "SELECT \"VALUE\" FROM GT_DELTA.GT_DELTA__DV".to_string(),
            format!("SELECT \"VALUE\" FROM {o}.DV"),
        ),
        (
            "SELECT \"VALUE\" FROM GT_DELTA.GT_DELTA__DV WHERE \"VALUE\" > 2 \
             ORDER BY \"VALUE\" DESC LIMIT 3"
                .to_string(),
            format!(
                "SELECT \"VALUE\" FROM {o}.DV WHERE \"VALUE\" > 2 ORDER BY \"VALUE\" DESC LIMIT 3"
            ),
        ),
        (
            "SELECT LETTER, COUNT(*), SUM(\"NUMBER\") FROM GT_DELTA.GT_DELTA__PARTITIONED \
             GROUP BY LETTER"
                .to_string(),
            format!(
                "SELECT LETTER, COUNT(*), SUM(\"NUMBER\") FROM {o}.PARTITIONED GROUP BY LETTER"
            ),
        ),
        (
            "SELECT COUNT(DISTINCT LETTER) FROM GT_DELTA.GT_DELTA__PARTITIONED".to_string(),
            format!("SELECT COUNT(DISTINCT LETTER) FROM {o}.PARTITIONED"),
        ),
        (
            "SELECT \"NUMBER\" FROM GT_DELTA.GT_DELTA__PARTITIONED WHERE LETTER IS NULL"
                .to_string(),
            format!("SELECT \"NUMBER\" FROM {o}.PARTITIONED WHERE LETTER IS NULL"),
        ),
        (
            format!(
                "SELECT p.LETTER, d.C_NAME FROM GT_DELTA.GT_DELTA__PARTITIONED p \
                 JOIN GT_DELTA.{dim} d ON p.\"NUMBER\" = d.C_CUSTKEY"
            ),
            format!(
                "SELECT p.LETTER, d.C_NAME FROM {o}.PARTITIONED p \
                 JOIN GT_DELTA.{dim} d ON p.\"NUMBER\" = d.C_CUSTKEY"
            ),
        ),
    ] {
        assert_same_rows(&mut conn, &virtual_sql, &oracle_sql);
    }

    let rows = conn.query_scalar_i64("SELECT COUNT(*) FROM GT_DELTA.GT_DELTA__CM");
    let ids = conn.query_scalar_i64("SELECT COUNT(ID) FROM GT_DELTA.GT_DELTA__CM");
    assert!(rows > 0, "the name-mapped table holds rows");
    assert_eq!(
        ids, rows,
        "every row reads ID through the column's physical name"
    );
}

/// Scenario: A Parquet generic table returns its directory's rows with partition values
#[test]
fn parquet_generic_table_matches_native_rows() {
    setup();
    let mut conn = exa_conn();
    create_oracle_tables(&mut conn);
    let ns = ["gt_parquet"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    let base = register_generic_table(WAREHOUSE_VENDED, &ns, "hive", "parquet", None);
    write_hive_directory(&base);
    create_lakekeeper_vs(&mut conn, "GT_PARQUET", "gt_parquet");

    let o = ORACLE_SCHEMA;
    for (virtual_sql, oracle_sql) in [
        (
            "SELECT REGION, \"YEAR\", ID, NAME FROM GT_PARQUET.HIVE".to_string(),
            format!("SELECT REGION, \"YEAR\", ID, NAME FROM {o}.HIVE"),
        ),
        (
            "SELECT ID, NAME FROM GT_PARQUET.HIVE WHERE REGION = 'us'".to_string(),
            format!("SELECT ID, NAME FROM {o}.HIVE WHERE REGION = 'us'"),
        ),
        (
            "SELECT \"YEAR\", COUNT(*) FROM GT_PARQUET.HIVE GROUP BY \"YEAR\"".to_string(),
            format!("SELECT \"YEAR\", COUNT(*) FROM {o}.HIVE GROUP BY \"YEAR\""),
        ),
    ] {
        assert_same_rows(&mut conn, &virtual_sql, &oracle_sql);
    }
}

/// Scenario: A generic table is read with the storage credential of an Iceberg table
#[test]
fn generic_tables_read_with_the_storage_credential_of_an_iceberg_table() {
    setup();
    let mut conn = exa_conn();
    let ns = [E2E_NAMESPACE, "gt_creds"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "sales", "basic_partitioned", None);
    let scans = register_generic_table(WAREHOUSE_VENDED, &ns, "scans", "pdf", None);
    write_object_under(&scans, "a.pdf", "a file");
    let include = "GT_CREDS__SALES,GT_CREDS__SCANS";
    let static_keys = lakekeeper_connection_password(WAREHOUSE_VENDED, false);
    let password = vended();
    // The vended CONNECTION holds no storage key, so its rows come through the vended credential.
    assert!(password.access_key.is_empty() && password.secret_key.is_empty());
    let url_signer = |conn: &mut ExaConn, vs: &str| {
        let sql = format!("SELECT FILE_URL FROM {vs}.GT_CREDS__SCANS");
        let url = reqwest::Url::parse(&value_to_string(&conn.query_columns(&sql)[0][0]))
            .expect("FILE_URL is a URL");
        let param = |name: &str| {
            url.query_pairs()
                .find(|(key, _)| key == name)
                .map(|(_, v)| v.into_owned())
        };
        let credential = param("X-Amz-Credential").expect("FILE_URL is SigV4 presigned");
        (
            credential.split('/').next().unwrap_or_default().to_string(),
            param("X-Amz-Security-Token").is_some(),
        )
    };

    for (vs, conn_name, password) in [
        ("GT_CREDS_STATIC", CONN_GT_STATIC, &static_keys),
        ("GT_CREDS_VENDED", CONN_GT_VENDED, &password),
    ] {
        create_virtual_schema_with_password(
            &mut conn,
            &VsProps::new(vs, E2E_NAMESPACE)
                .with_catalog_conn_name(conn_name)
                .with_catalog_kind("LAKEKEEPER")
                .with_property("TABLE_INCLUDE", include),
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            password,
        );
        assert_eq!(
            enumerated_table_names(&mut conn, vs),
            ["GT_CREDS__SALES", "GT_CREDS__SCANS"]
        );
        let count = |conn: &mut ExaConn, table: &str| {
            conn.query_scalar_i64(&format!("SELECT COUNT(*) FROM {vs}.{table}"))
        };
        assert_eq!(count(&mut conn, "GT_CREDS__SALES"), 6, "{vs}");
        assert_eq!(count(&mut conn, "GT_CREDS__SCANS"), 1, "{vs}");
    }
    let (static_key, static_session) = url_signer(&mut conn, "GT_CREDS_STATIC");
    assert!(
        static_key == static_keys.access_key && !static_session,
        "signed with the static keys"
    );
    let (vended_key, vended_session) = url_signer(&mut conn, "GT_CREDS_VENDED");
    assert!(
        vended_key != static_keys.access_key && vended_session,
        "signed with a vended session"
    );

    // Listed under vending, then read after the CONNECTION switched to its static keys.
    conn.execute(
        &build_create_connection_sql(
            CONN_GT_VENDED,
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            &static_keys,
        )
        .replacen("CREATE OR REPLACE CONNECTION", "ALTER CONNECTION", 1),
    );
    assert_eq!(
        conn.query_scalar_i64("SELECT COUNT(*) FROM GT_CREDS_VENDED.GT_CREDS__SALES"),
        6
    );
    let (switched_key, switched_session) = url_signer(&mut conn, "GT_CREDS_VENDED");
    assert!(
        switched_key == static_keys.access_key && !switched_session,
        "signed with the static keys"
    );
}

/// Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint
#[test]
fn stale_generic_note_is_refused_with_refresh_hint() {
    setup();
    let mut conn = exa_conn();
    let ns = ["gt_stale"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    for table in ["dropped", "reformatted", "repdf"] {
        drop_generic_table(WAREHOUSE_VENDED, &ns, table);
        delta_generic(&ns, table, "basic_partitioned", None);
    }
    create_lakekeeper_vs(&mut conn, "GT_STALE", "gt_stale");
    let count = "SELECT COUNT(*) FROM GT_STALE.REFORMATTED";
    let as_delta = sorted_rows(&mut conn, count);

    for table in ["dropped", "reformatted", "repdf"] {
        drop_generic_table(WAREHOUSE_VENDED, &ns, table);
    }
    let base = register_generic_table(WAREHOUSE_VENDED, &ns, "reformatted", "parquet", None);
    upload_vendored_data_files("basic_partitioned", &base);
    register_generic_table(WAREHOUSE_VENDED, &ns, "repdf", "pdf", None);

    // The load's format picks the reader: the same data files, recreated as Parquet, still read.
    assert_eq!(sorted_rows(&mut conn, count), as_delta);
    for (table, cause) in [
        ("DROPPED", "not a loadable generic table"),
        ("REPDF", "no longer match its format"),
    ] {
        let sql = format!("SELECT * FROM GT_STALE.{table}");
        let message = error_text(&conn.try_execute(&sql), &sql);
        for expected in [
            format!("gt_stale.{}", table.to_lowercase()).as_str(),
            cause,
            "ALTER VIRTUAL SCHEMA ... REFRESH",
        ] {
            assert!(
                message.contains(expected),
                "{sql}: must name {expected}: {message}"
            );
        }
    }
}

/// Scenario: A scoped refresh loads only the requested generic tables
#[test]
fn scoped_refresh_loads_only_the_requested_generic_table() {
    setup();
    let mut conn = exa_conn();
    let ns = ["gt_scoped"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "alpha", "basic_partitioned", None);
    let second = delta_generic(&ns, "beta", "table-with-dv-small", None);
    let broken = format!("{second}/_delta_log/00000000000000000099.json");
    delete_fixture_object(&broken);
    create_lakekeeper_vs(&mut conn, "GT_SCOPED", "gt_scoped");
    let skipped = skipped_entries(&mut conn, "GT_SCOPED");
    assert!(
        skipped.is_empty(),
        "both tables read at CREATE: {skipped:?}"
    );

    // A gap in the beta table's log makes it unreadable, so loading it fails the refresh.
    write_object_under(&second, "_delta_log/00000000000000000099.json", "{}");
    conn.execute("ALTER VIRTUAL SCHEMA GT_SCOPED REFRESH TABLES ALPHA");
    let mut tables = enumerated_table_names(&mut conn, "GT_SCOPED");
    tables.sort();
    let skipped = skipped_entries(&mut conn, "GT_SCOPED");
    assert_eq!(tables, ["ALPHA", "BETA"], "skipped: {skipped:?}");
    assert_eq!(
        conn.query_scalar_i64("SELECT COUNT(*) FROM GT_SCOPED.ALPHA"),
        6
    );

    assert_query_fails(
        &mut conn,
        "ALTER VIRTUAL SCHEMA GT_SCOPED REFRESH TABLES BETA",
        &["table 'BETA' cannot be read", "TABLE_EXCLUDE"],
    );
    let mut tables = enumerated_table_names(&mut conn, "GT_SCOPED");
    tables.sort();
    assert_eq!(
        tables,
        ["ALPHA", "BETA"],
        "a failed refresh changes nothing"
    );
    delete_fixture_object(&broken);
}

/// Scenario: A Lakekeeper generic table reports its doc as its comment
#[test]
fn generic_tables_report_doc_as_comment() {
    setup();
    let mut conn = exa_conn();
    let ns = ["gt_comments"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "documented", "basic_partitioned", Some("orders"));
    delta_generic(&ns, "plain", "basic_partitioned", None);
    let hive = register_generic_table(WAREHOUSE_VENDED, &ns, "hive", "parquet", Some("regions"));
    write_hive_directory(&hive);
    create_lakekeeper_vs(&mut conn, "GT_COMMENTS", "gt_comments");

    assert_eq!(
        table_comment(&mut conn, "GT_COMMENTS", "DOCUMENTED"),
        json!("orders")
    );
    assert_eq!(
        table_comment(&mut conn, "GT_COMMENTS", "PLAIN"),
        json!(null)
    );
    assert_eq!(
        table_comment(&mut conn, "GT_COMMENTS", "HIVE"),
        json!("regions")
    );
}

/// Scenario: One batch-check per pushdown decides every table that no earlier pushdown of the statement checked
/// Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog
/// Scenario: A file table is permission-checked as a generic table
#[test]
fn permission_check_covers_generic_tables() {
    setup();
    permission_setup();
    let mut sys = exa_conn();
    let ns = ["gt_permission"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "sales", "basic_partitioned", None);
    let scans = register_generic_table(WAREHOUSE_VENDED, &ns, "scans", "pdf", None);
    write_object_under(&scans, "a.pdf", "a file");
    let vs = "GT_PERMISSION";
    create_virtual_schema_with_password(
        &mut sys,
        &VsProps::new(vs, "gt_permission")
            .with_catalog_conn_name("GT_PERMISSION_CREDS")
            .with_catalog_kind("LAKEKEEPER"),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &vended().with_permission_check(PERMISSION_TEMPLATE),
    );
    for user in [ALLOWED_USER, DENIED_USER] {
        sys.execute(&format!("GRANT SELECT ON SCHEMA {vs} TO {}", user.0));
    }
    grant_on_vended_warehouse(&mapped_principal(ALLOWED_USER), "select");

    let sql = format!("SELECT COUNT(*) FROM {vs}.SALES");
    assert_eq!(connect_as(ALLOWED_USER).query_scalar_i64(&sql), 6);
    assert_refused(DENIED_USER, &sql, &["gt_permission.sales"], &[]);
    let files = format!("SELECT FILE_URL FROM {vs}.SCANS");
    assert_eq!(connect_as(ALLOWED_USER).query_columns(&files)[0].len(), 1);
    assert_refused(DENIED_USER, &files, &["gt_permission.scans"], &[]);
}

/// Gives `user_id` `relation` on the whole vended warehouse; a held grant is left as it is.
pub(super) fn grant_on_vended_warehouse(user_id: &str, relation: &str) {
    let url = format!(
        "{}/permissions/warehouse/{}/assignments",
        management_base(),
        warehouse_id_by_name(WAREHOUSE_VENDED)
    );
    let resp = http_client()
        .post(&url)
        .bearer_auth(keycloak_client_credentials_token())
        .json(&json!({"writes": [{"type": relation, "user": user_id}], "deletes": []}))
        .send()
        .unwrap_or_else(|e| panic!("POST {url}: {e}"));
    let status = resp.status();
    let body = resp.text().unwrap_or_default();
    assert!(
        status.is_success() || body.contains("already exists"),
        "grant {relation} on {WAREHOUSE_VENDED} to {user_id} returned {status}: {body}"
    );
}
