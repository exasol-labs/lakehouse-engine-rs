//! Shared provisioning for the `exasol-e2e` binaries. Helpers panic, never skip,
//! when the local stack is unavailable.

use super::exasol_ws::ExaConn;
pub use super::exasol_ws::error_text;
pub use super::exasol_ws::parse_int;
use super::seed::{
    DECIMAL_18_0_VALUES_TEXT, E2E_DIM_TABLE, E2E_FACT_TABLE, FIXED_16_VALUES_TEXT,
    build_seed_catalog,
};
use super::stack::{
    CatalogConnectionPassword, PROXY_ADAPTER_SCHEMA, assert_resolves_only_through_proxy,
    build_create_connection_sql, exasol_host, exasol_sql_port, iceberg_catalog_url,
    iceberg_catalog_url_internal, lakehouse_engine_so_path, local_stack_connection_password,
    put_to_bucketfs, seaweedfs_url, upload_to_bucketfs, url_host, wait_for_proxy,
};

use futures::TryStreamExt;
use iceberg::scan::FileScanTaskDeleteFile;
use iceberg::spec::{DataContentType, DataFileFormat};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use std::collections::HashMap;
use std::sync::OnceLock;

pub const SYS_PASSWORD: &str = "exasol";
pub const SCHEMA_NAME: &str = "LHVS";
pub const ADAPTER_SCRIPT_NAME: &str = "LAKEHOUSE_ADAPTER";
pub const SCAN_SCRIPT_NAME: &str = "LAKEHOUSE_SCAN";
/// Plain LUA DDL, not a Rust entry point: does the cross-node `GROUP BY shard_key` fan-out.
pub const DISTRIBUTOR_SCRIPT_NAME: &str = "LAKEHOUSE_DISTRIBUTE_FILES";

pub const VERSION_SCRIPT_NAME: &str = "LAKEHOUSE_VERSION";
pub const EXPORT_SCRIPT_NAME: &str = "LAKEHOUSE_EXPORT";
pub const SO_BUCKETFS_PUT_PATH: &str = "/default/udf/liblakehouse_engine.so";
/// No leading `/`, as `%udf_object` requires.
pub const SO_UDF_OBJECT_PATH: &str = "buckets/bfsdefault/default/udf/liblakehouse_engine.so";
pub const SLC_BUCKETFS_PUT_PATH: &str = "/default/slc/lakehouse-rustslc.tar.gz";
/// The `.so` only loads against an SLC with a matching SDK fingerprint.
pub const SLC_VERSION: &str = sdk_version_from_fingerprint();

/// `const` so `SLC_VERSION` stays a `&'static str` usable in inline format captures.
const fn sdk_version_from_fingerprint() -> &'static str {
    let bytes = exasol_udf_sdk::abi::EXA_SDK_FINGERPRINT.as_bytes();
    let mut end = 0;
    while end < bytes.len() && bytes[end] != b':' {
        end += 1;
    }
    assert!(end > 0 && end < bytes.len(), "malformed SDK fingerprint");
    match str::from_utf8(bytes.split_at(end).0) {
        Ok(version) => version,
        Err(_) => panic!("SDK fingerprint version field is not UTF-8"),
    }
}

pub const LANG_ALIAS: &str = "RUST";

/// The scalar UDF the pushed DataFusion SQL renders Exasol's `FLOAT_DIV` as (#370). A test-owned
/// copy, so a renamed engine constant fails the pushdown-shape checks.
pub const CHECKED_FLOAT_DIV_FN: &str = "vs_checked_float_div";

/// The scalar UDF the pushed DataFusion SQL renders Exasol's `DIV` over integer operands as.
pub const CHECKED_INT_DIV_FN: &str = "vs_checked_int_div";

pub const DEFAULT_CATALOG_CONN_NAME: &str = "LAKEHOUSE_CATALOG_CREDS";

/// Replaces any existing `RUST=` entry; this Exasol is dedicated to lakehouse-engine.
pub fn install_slc() {
    // Docker runs the host's native image, so the Exasol container shares this process's arch.
    let arch_suffix = if cfg!(target_arch = "aarch64") {
        "-aarch64"
    } else {
        ""
    };
    let slc_url = format!(
        "https://github.com/exasol-labs/language-container-rs/releases/download/v{SLC_VERSION}/lc-rust-{SLC_VERSION}{arch_suffix}.tar.gz"
    );
    let tarball_bytes = reqwest::blocking::get(&slc_url)
        .unwrap_or_else(|e| panic!("download SLC {SLC_VERSION} from {slc_url}: {e}"))
        .bytes()
        .unwrap_or_else(|e| panic!("read SLC tarball bytes: {e}"));
    assert!(
        !tarball_bytes.is_empty(),
        "SLC tarball is empty — download failed"
    );

    put_to_bucketfs(tarball_bytes.to_vec(), SLC_BUCKETFS_PUT_PATH);

    let mut conn = exa_conn();
    let rust_def = format!(
        "{LANG_ALIAS}=localzmq+protobuf:///bfsdefault/default/slc/lakehouse-rustslc?lang=rust#buckets/bfsdefault/default/slc/lakehouse-rustslc/exaudf/exaudfclient"
    );
    let current = conn.query_columns(
        "SELECT SYSTEM_VALUE FROM EXA_PARAMETERS WHERE PARAMETER_NAME='SCRIPT_LANGUAGES'",
    );
    let current_val = current
        .first()
        .and_then(|col| col.first())
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let preserved = current_val
        .split_whitespace()
        .filter(|s| !s.starts_with(&format!("{LANG_ALIAS}=")))
        .collect::<Vec<_>>()
        .join(" ");
    let new_val = format!("{preserved} {rust_def}");
    conn.execute(&format!(
        "ALTER SYSTEM SET SCRIPT_LANGUAGES = '{}'",
        new_val.trim()
    ));
}

pub fn upload_so() {
    let so_path = lakehouse_engine_so_path();
    upload_to_bucketfs(&so_path, SO_BUCKETFS_PUT_PATH);
}

pub fn exa_conn() -> ExaConn {
    ExaConn::connect(&exasol_host(), exasol_sql_port(), "sys", SYS_PASSWORD)
}

/// The [`exa_session`] setting that keeps the session defaults.
pub const DEFAULT_SESSION: &str = "";
/// A date format under which no ISO date text parses.
pub const DMY: &str = "NLS_DATE_FORMAT = 'DD.MM.YYYY'";

/// An [`exa_conn`] whose session applies `setting`, such as [`DMY`]; [`DEFAULT_SESSION`] keeps
/// the defaults.
pub fn exa_session(setting: &str) -> ExaConn {
    let mut conn = exa_conn();
    if !setting.is_empty() {
        conn.execute(&format!("ALTER SESSION SET {setting}"));
    }
    conn
}

/// For credential-bearing DDL: an Exasol error may echo the statement, so failures omit the SQL.
pub fn exa_conn_redacting() -> ExaConn {
    ExaConn::connect_redacting(&exasol_host(), exasol_sql_port(), "sys", SYS_PASSWORD)
}

/// All `CREATE OR REPLACE`, so concurrent recreation across binaries is harmless.
pub fn create_schema_and_scripts(conn: &mut ExaConn) {
    create_schema_and_scripts_in(conn, SCHEMA_NAME);
}

pub fn create_schema_and_scripts_in(conn: &mut ExaConn, schema: &str) {
    create_schema_and_scripts_with_env(conn, schema, &[], &[]);
}

/// Installs the scripts once the forward proxy answers, after asserting that the host of each
/// `proxied_urls` entry resolves only through the proxy, so a request that bypasses it fails.
/// A second proxy setting needs its own `schema`, because replacing a schema's scripts changes
/// the proxy of every virtual schema built on them.
pub fn create_proxied_schema_and_scripts(
    conn: &mut ExaConn,
    schema: &str,
    adapter_env: &[(&str, &str)],
    scan_env: &[(&str, &str)],
    proxied_urls: &[&str],
) {
    wait_for_proxy();
    for url in proxied_urls {
        assert_resolves_only_through_proxy(url_host(url));
    }
    create_schema_and_scripts_with_env(conn, schema, adapter_env, scan_env);
}

/// Each `(name, value)` pair becomes one `%env` line of the adapter or the scan script. The
/// export script takes the adapter's lines, because it calls the catalog as the adapter does.
pub fn create_schema_and_scripts_with_env(
    conn: &mut ExaConn,
    schema: &str,
    adapter_env: &[(&str, &str)],
    scan_env: &[(&str, &str)],
) {
    let env_lines = |env: &[(&str, &str)]| -> String {
        env.iter()
            .map(|(name, value)| format!("%env {name}={value};\n"))
            .collect()
    };
    let adapter_env = env_lines(adapter_env);
    let scan_env = env_lines(scan_env);
    conn.execute(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"));
    conn.execute(&format!(
        r#"CREATE OR REPLACE {LANG_ALIAS} ADAPTER SCRIPT {schema}.{ADAPTER_SCRIPT_NAME} AS
{adapter_env}%udf_object {SO_UDF_OBJECT_PATH}
/"#
    ));
    conn.execute(&format!(
        r#"CREATE OR REPLACE {LANG_ALIAS} SCALAR SCRIPT {schema}.{SCAN_SCRIPT_NAME}(common VARCHAR(2000000), files VARCHAR(2000000))
EMITS (...) AS
{scan_env}%udf_object {SO_UDF_OBJECT_PATH}
/"#
    ));
    conn.execute(&format!(
        r#"CREATE OR REPLACE {LANG_ALIAS} SCALAR SCRIPT {schema}.{VERSION_SCRIPT_NAME}()
RETURNS VARCHAR(100) AS
%udf_object {SO_UDF_OBJECT_PATH}
/"#
    ));
    conn.execute(&format!(
        r#"CREATE OR REPLACE {LANG_ALIAS} SET SCRIPT {schema}.{EXPORT_SCRIPT_NAME}(...)
RETURNS DECIMAL(18,0) AS
{adapter_env}%udf_object {SO_UDF_OBJECT_PATH}
/"#
    ));
    conn.execute(&format!(
        r#"CREATE OR REPLACE LUA SET SCRIPT {schema}.{DISTRIBUTOR_SCRIPT_NAME}(files VARCHAR(2000000))
EMITS (files VARCHAR(2000000)) AS
function run(ctx)
    repeat
        ctx.emit(ctx.files)
    until not ctx.next()
end
/"#
    ));
}

// The E2E stacks are single-node, where the default factor of 1 yields one shard, so the
// suites pin the smallest factor that still fans out through the distributor.
pub const E2E_PARALLELISM_FACTOR: usize = 2;

pub struct VsProps<'a> {
    vs_name: &'a str,
    adapter_schema: &'a str,
    namespace: &'a str,
    catalog_conn_name: &'a str,
    parallelism_factor: Option<usize>,
    join_broadcast_max_bytes: Option<&'a str>,
    catalog_kind: Option<&'a str>,
    merge_schema: Option<&'a str>,
    hive_partitioning: Option<&'a str>,
    properties: Vec<(&'a str, &'a str)>,
}

impl<'a> VsProps<'a> {
    pub fn new(vs_name: &'a str, namespace: &'a str) -> Self {
        Self {
            vs_name,
            adapter_schema: SCHEMA_NAME,
            namespace,
            catalog_conn_name: DEFAULT_CATALOG_CONN_NAME,
            parallelism_factor: Some(E2E_PARALLELISM_FACTOR),
            join_broadcast_max_bytes: None,
            catalog_kind: None,
            merge_schema: None,
            hive_partitioning: None,
            properties: Vec::new(),
        }
    }

    pub fn with_adapter_schema(mut self, schema: &'a str) -> Self {
        self.adapter_schema = schema;
        self
    }

    pub fn with_parallelism_factor(mut self, factor: usize) -> Self {
        self.parallelism_factor = Some(factor);
        self
    }

    /// Leaves the adapter's own default in force.
    pub fn without_parallelism_factor(mut self) -> Self {
        self.parallelism_factor = None;
        self
    }

    pub fn with_join_broadcast_max_bytes(mut self, bytes: &'a str) -> Self {
        self.join_broadcast_max_bytes = Some(bytes);
        self
    }

    pub fn with_catalog_conn_name(mut self, name: &'a str) -> Self {
        self.catalog_conn_name = name;
        self
    }

    /// Served by the proxy-only scripts, through a CONNECTION of its own that names the
    /// `-via-proxy` addresses.
    pub fn proxied(self, conn_name: &'a str) -> Self {
        self.with_adapter_schema(PROXY_ADAPTER_SCHEMA)
            .with_catalog_conn_name(conn_name)
    }

    pub fn with_catalog_kind(mut self, kind: &'a str) -> Self {
        self.catalog_kind = Some(kind);
        self
    }

    pub fn with_merge_schema(mut self, merge_schema: &'a str) -> Self {
        self.merge_schema = Some(merge_schema);
        self
    }

    pub fn with_hive_partitioning(mut self, hive_partitioning: &'a str) -> Self {
        self.hive_partitioning = Some(hive_partitioning);
        self
    }

    /// Any further property; the value reaches Exasol verbatim, multi-line text included.
    pub fn with_property(mut self, name: &'a str, value: &'a str) -> Self {
        self.properties.push((name, value));
        self
    }
}

/// VS properties use docker-network-internal URLs because the adapter UDF runs inside
/// the Exasol container.
#[track_caller]
pub fn create_virtual_schema(conn: &mut ExaConn, props: &VsProps) {
    let resp = try_create_virtual_schema(conn, props);
    assert_virtual_schema_created(conn, props, &resp);
}

pub fn try_create_virtual_schema(conn: &mut ExaConn, props: &VsProps) -> serde_json::Value {
    let password = local_stack_connection_password();
    let catalog_uri = iceberg_catalog_url_internal();
    try_create_virtual_schema_with_password(conn, props, &catalog_uri, &password)
}

fn optional_clause(key: &str, value: Option<impl std::fmt::Display>) -> String {
    value
        .map(|v| format!("\n  {key} = '{v}'"))
        .unwrap_or_default()
}

#[track_caller]
pub fn create_virtual_schema_with_password(
    conn: &mut ExaConn,
    props: &VsProps,
    catalog_uri: &str,
    password: &CatalogConnectionPassword,
) {
    let resp = try_create_virtual_schema_with_password(conn, props, catalog_uri, password);
    assert_virtual_schema_created(conn, props, &resp);
}

#[track_caller]
fn assert_virtual_schema_created(conn: &ExaConn, props: &VsProps, resp: &serde_json::Value) {
    conn.assert_ok(resp, &format!("CREATE VIRTUAL SCHEMA {}", props.vs_name));
}

pub fn try_create_virtual_schema_with_password(
    conn: &mut ExaConn,
    props: &VsProps,
    catalog_uri: &str,
    password: &CatalogConnectionPassword,
) -> serde_json::Value {
    let create_conn_sql =
        build_create_connection_sql(props.catalog_conn_name, catalog_uri, password);
    conn.execute(&create_conn_sql);

    grant_connection_access_to_vs_owner(conn, props.catalog_conn_name);

    let _ = conn.try_execute(&format!(
        "DROP VIRTUAL SCHEMA IF EXISTS {} CASCADE",
        props.vs_name
    ));

    let parallelism_clause = optional_clause("PARALLELISM_FACTOR ", props.parallelism_factor);
    let join_clause = optional_clause("JOIN_BROADCAST_MAX_BYTES", props.join_broadcast_max_bytes);
    let catalog_kind_clause = optional_clause("CATALOG_KIND", props.catalog_kind);
    let merge_schema_clause = optional_clause("MERGE_SCHEMA", props.merge_schema);
    let hive_partitioning_clause = optional_clause("HIVE_PARTITIONING", props.hive_partitioning);
    let property_clauses: String = props
        .properties
        .iter()
        .map(|(name, value)| format!("\n  {name} = '{}'", value.replace('\'', "''")))
        .collect();
    // Exasol rejects `NAMESPACE = ''`.
    let namespace_clause = if props.namespace.is_empty() {
        String::new()
    } else {
        format!("\n  NAMESPACE   = '{}'", props.namespace)
    };

    conn.try_execute(&format!(
        r#"CREATE VIRTUAL SCHEMA {vs_name}
USING {adapter_schema}.{ADAPTER_SCRIPT_NAME} WITH
  CATALOG_CONNECTION  = '{catalog_conn_name}'
  ALLOW_HTTP          = 'true'{namespace_clause}{parallelism_clause}{join_clause}{catalog_kind_clause}{merge_schema_clause}{hive_partitioning_clause}{property_clauses}"#,
        vs_name = props.vs_name,
        adapter_schema = props.adapter_schema,
        catalog_conn_name = props.catalog_conn_name,
    ))
}

pub fn current_user(conn: &mut ExaConn) -> String {
    let cols = conn.query_columns("SELECT CURRENT_USER");
    cols.first()
        .and_then(|col| col.first())
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| panic!("SELECT CURRENT_USER returned no value: {cols:?}"))
}

pub fn grant_connection_access_to_vs_owner(conn: &mut ExaConn, conn_name: &str) {
    let owner = current_user(conn);
    if owner.eq_ignore_ascii_case("SYS") {
        return;
    }
    for script in [ADAPTER_SCRIPT_NAME, SCAN_SCRIPT_NAME] {
        conn.execute(&format!(
            "GRANT ACCESS ON CONNECTION {conn_name} FOR SCRIPT {SCHEMA_NAME}.{script} TO {owner}"
        ));
    }
}

pub fn projection_rows(conn: &mut ExaConn, table: &str) -> Vec<(i64, String, f64)> {
    let cols = conn.query_columns(&format!("SELECT id, name, score FROM {table} ORDER BY id"));
    assert_eq!(
        cols.len(),
        3,
        "expected 3 columns (id, name, score): {cols:?}"
    );
    (0..cols[0].len())
        .map(|i| {
            let id = parse_int(&cols[0][i]);
            let name = cols[1][i]
                .as_str()
                .unwrap_or_else(|| panic!("name not string: {:?}", cols[1][i]))
                .to_string();
            let score = cols[2][i]
                .as_f64()
                .or_else(|| cols[2][i].as_str().and_then(|s| s.parse().ok()))
                .unwrap_or_else(|| panic!("score not numeric: {:?}", cols[2][i]));
            (id, name, score)
        })
        .collect()
}

pub fn enumerated_table_names(conn: &mut ExaConn, vs_name: &str) -> Vec<String> {
    let cols = conn.query_columns(&format!(
        "SELECT TABLE_NAME FROM SYS.EXA_ALL_TABLES WHERE TABLE_SCHEMA = '{vs_name}'"
    ));
    cols.first()
        .map(|c| {
            c.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_uppercase()))
                .collect()
        })
        .unwrap_or_default()
}

pub fn explain_virtual_sql(conn: &mut ExaConn, query_sql: &str) -> String {
    let resp = conn.execute(&format!("EXPLAIN VIRTUAL {query_sql}"));
    let result_set = &resp["responseData"]["results"][0]["resultSet"];
    conn.fetch_result_columns(result_set)
        .iter()
        .flat_map(|col| col.iter())
        .filter_map(|v| v.as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

/// The complete, directly submittable adapter-generated statement, unlike
/// `explain_virtual_sql`'s joined blob.
pub fn isolated_pushdown_statement(conn: &mut ExaConn, query_sql: &str) -> String {
    let mut statements = pushdown_statements(conn, query_sql);
    if statements.len() != 1 {
        panic!(
            "EXPLAIN VIRTUAL returned {} pushdowns, not one, for:\n{query_sql}",
            statements.len()
        );
    }
    statements.remove(0)
}

/// One adapter-generated statement per pushdown request of `query_sql`, in `EXPLAIN VIRTUAL`
/// row order.
pub fn pushdown_statements(conn: &mut ExaConn, query_sql: &str) -> Vec<String> {
    const PUSHDOWN_SQL_COLUMN: usize = 1;
    let resp = conn.execute(&format!("EXPLAIN VIRTUAL {query_sql}"));
    let result_set = &resp["responseData"]["results"][0]["resultSet"];
    let cols = conn.fetch_result_columns(result_set);
    if cols.len() != 4 {
        panic!(
            "EXPLAIN VIRTUAL returned {} columns, not 4, for:\n{query_sql}",
            cols.len()
        );
    }
    cols[PUSHDOWN_SQL_COLUMN]
        .iter()
        .map(|cell| {
            cell.as_str()
                .unwrap_or_else(|| {
                    panic!(
                        "EXPLAIN VIRTUAL PUSHDOWN_SQL cell was not a string for:\n{query_sql}\n\
                         got: {cell:?}"
                    )
                })
                .to_string()
        })
        .collect()
}

pub fn parse_numeric(v: &serde_json::Value) -> f64 {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("expected numeric value, got: {v:?}"))
}

pub fn split_s3_bucket_and_key(uri: &str) -> (&str, &str) {
    let without_scheme = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("s3a://"))
        .unwrap_or_else(|| panic!("expected an s3/s3a URI, got: {uri}"));
    without_scheme
        .split_once('/')
        .unwrap_or_else(|| panic!("expected a <bucket>/<key> URI, got: {uri}"))
}

pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
}

pub fn local_stack_s3_store(bucket: &str) -> AmazonS3 {
    let creds = local_stack_connection_password();
    AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region(&creds.region)
        .with_access_key_id(&creds.access_key)
        .with_secret_access_key(&creds.secret_key)
        // The CONNECTION names the Docker-network endpoint; the test process needs the host one.
        .with_endpoint(seaweedfs_url())
        .with_allow_http(true)
        .with_virtual_hosted_style_request(!creds.path_style)
        .build()
        .unwrap_or_else(|e| panic!("configure SeaweedFS object store for bucket '{bucket}': {e}"))
}

/// A committed data file and the delete files iceberg-rust's scan planner applies to it.
#[derive(Debug, Clone)]
pub struct FixtureFile {
    /// Absolute, as the table metadata records it.
    pub path: String,
    pub deletes: Vec<FixtureDelete>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FixtureDelete {
    Positional {
        path: String,
    },
    DeletionVector {
        path: String,
        content_offset: u64,
        record_count: u64,
    },
    Other {
        path: String,
        content: DataContentType,
    },
}

impl FixtureDelete {
    pub fn path(&self) -> &str {
        match self {
            Self::Positional { path }
            | Self::DeletionVector { path, .. }
            | Self::Other { path, .. } => path,
        }
    }

    fn from_task(delete: &FileScanTaskDeleteFile) -> Self {
        let path = delete.file_path().to_string();
        match (delete.file_type(), delete.file_format()) {
            (DataContentType::PositionDeletes, DataFileFormat::Puffin) => Self::DeletionVector {
                path,
                content_offset: delete
                    .content_offset()
                    .expect("a deletion vector records its blob offset"),
                record_count: delete
                    .record_count()
                    .expect("a deletion vector records its cardinality"),
            },
            (DataContentType::PositionDeletes, _) => Self::Positional { path },
            (content, _) => Self::Other { path, content },
        }
    }
}

/// Plans through iceberg-rust, not the adapter, so a fixture guard holds whatever the engine does.
pub async fn resolve_fixture_files(namespace: &str, table: &str) -> Vec<FixtureFile> {
    let catalog = build_seed_catalog(&iceberg_catalog_url(), "s3://warehouse/", "fixture-files")
        .await
        .unwrap_or_else(|e| panic!("connect to the Iceberg REST catalog for {table}: {e:#}"));
    let ident = TableIdent::new(
        NamespaceIdent::new(namespace.to_string()),
        table.to_string(),
    );
    let loaded = catalog
        .load_table(&ident)
        .await
        .unwrap_or_else(|e| panic!("load {namespace}.{table}: {e}"));
    let tasks: Vec<_> = loaded
        .scan()
        .select_all()
        .build()
        .unwrap_or_else(|e| panic!("build a scan of {table}: {e}"))
        .plan_files()
        .await
        .unwrap_or_else(|e| panic!("plan the files of {table}: {e}"))
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("collect the file tasks of {table}: {e}"));
    tasks
        .iter()
        .map(|task| FixtureFile {
            path: task.data_file_path().to_string(),
            deletes: task
                .deletes()
                .iter()
                .map(FixtureDelete::from_task)
                .collect(),
        })
        .collect()
}

/// Straddles both fact-side data files, so per-shard join results must merge across a
/// shard boundary.
pub const ORDERDATE_LOWER_BOUND: &str = "2024-01-05";

pub fn vs_dim_table(vs_name: &str) -> String {
    format!("{vs_name}.{}", E2E_DIM_TABLE.to_uppercase())
}

pub fn vs_fact_table(vs_name: &str) -> String {
    format!("{vs_name}.{}", E2E_FACT_TABLE.to_uppercase())
}

pub fn join_query(vs_name: &str) -> String {
    format!(
        "SELECT c.C_NAME, o.O_ORDERDATE FROM {} o \
         JOIN {} c ON o.O_CUSTKEY = c.C_CUSTKEY \
         WHERE o.O_ORDERDATE >= DATE '{ORDERDATE_LOWER_BOUND}'",
        vs_fact_table(vs_name),
        vs_dim_table(vs_name)
    )
}

pub fn has_broadcast_join_block(pushed_sql: &str) -> bool {
    pushed_sql.contains(BROADCAST_JOIN)
}

/// Only the N-scan wrapper emits the subquery alias form `AS "LHS_T{i}"`. The broadcast
/// path names `LHS_T*` relations inside its scan spec, never as a subquery alias.
pub fn has_two_scan_wrapper(pushed_sql: &str) -> bool {
    has_n_scan_wrapper(pushed_sql, 2)
}

/// Also requires no `LHS_T{n}`, so a 3-table wrapper is never mistaken for a 4-table one.
pub fn has_n_scan_wrapper(pushed_sql: &str, n: usize) -> bool {
    (0..n).all(|i| pushed_sql.contains(&format!(r#"AS "LHS_T{i}""#)))
        && !pushed_sql.contains(&format!(r#"AS "LHS_T{n}""#))
}

pub fn fetch_join_rows(conn: &mut ExaConn, vs_name: &str) -> Vec<(String, String)> {
    let cols = conn.query_columns(&join_query(vs_name));
    columns_to_sorted_pairs(&cols)
}

pub fn columns_to_sorted_pairs(cols: &[Vec<serde_json::Value>]) -> Vec<(String, String)> {
    assert_eq!(
        cols.len(),
        2,
        "expected 2 result columns, got {}",
        cols.len()
    );
    let mut rows: Vec<(String, String)> = cols[0]
        .iter()
        .zip(cols[1].iter())
        .map(|(name, date)| (value_to_string(name), value_to_string(date)))
        .collect();
    rows.sort();
    rows
}

/// Each column's raw persisted note, keyed by its Exasol column name.
fn persisted_column_notes(conn: &mut ExaConn, vs_name: &str, table: &str) -> Vec<(String, String)> {
    let cols = conn.query_columns(&format!(
        "SELECT COLUMN_NAME, ADAPTER_NOTES FROM SYS.EXA_ALL_VIRTUAL_COLUMNS \
         WHERE COLUMN_SCHEMA='{vs_name}' AND COLUMN_TABLE='{table}' ORDER BY COLUMN_NAME"
    ));
    assert!(
        !cols[0].is_empty(),
        "{vs_name}.{table}: no virtual columns persisted"
    );
    cols[0]
        .iter()
        .zip(&cols[1])
        .map(|(name, notes)| {
            let notes = notes
                .as_str()
                .unwrap_or_else(|| panic!("{name}: no column adapterNotes persisted"));
            (value_to_string(name), notes.to_string())
        })
        .collect()
}

/// Each column's persisted note, keyed by its Exasol column name.
pub fn column_adapter_notes(
    conn: &mut ExaConn,
    vs_name: &str,
    table: &str,
) -> Vec<(String, serde_json::Value)> {
    persisted_column_notes(conn, vs_name, table)
        .into_iter()
        .map(|(name, notes)| {
            let notes = serde_json::from_str(&notes).expect("column adapterNotes is JSON");
            (name, notes)
        })
        .collect()
}

/// Each column with its recorded partition position, `None` for a data column.
pub fn partition_positions(notes: &[(String, serde_json::Value)]) -> Vec<(&str, Option<u64>)> {
    notes
        .iter()
        .map(|(column, note)| {
            let position = note.get("partition").map(|position| {
                position
                    .as_u64()
                    .unwrap_or_else(|| panic!("{column}: a partition position is a number"))
            });
            (column.as_str(), position)
        })
        .collect()
}

/// A note carries only its known members and never a credential value.
pub fn assert_notes_well_formed(notes: &[(String, serde_json::Value)], secret: &str) {
    for (column, note) in notes {
        let members = note.as_object().expect("a note is one JSON object");
        assert!(
            members
                .keys()
                .all(|key| ["sourceType", "partition", "refused"].contains(&key.as_str())),
            "{column}: a note carries only sourceType, partition, and refused: {note}"
        );
        assert!(
            !note.to_string().contains(secret),
            "{column}: a note carries no credential value"
        );
    }
}

/// `column`'s note records a refusal naming `fragments`, the column stays declared, and
/// selecting it fails with that refusal while `ID` stays readable.
pub fn assert_refused_column(
    conn: &mut ExaConn,
    vs_name: &str,
    table: &str,
    column: &str,
    fragments: &[&str],
) {
    let notes = column_adapter_notes(conn, vs_name, table);
    let reason = note_of(&notes, column)["refused"]
        .as_str()
        .unwrap_or_else(|| panic!("{table}.{column} must record its refusal: {notes:?}"))
        .to_string();
    assert!(
        fragments.iter().all(|fragment| reason.contains(fragment)),
        "{table}.{column}'s refusal must name {fragments:?}: {reason}"
    );
    assert!(
        note_of(&notes, "ID").get("refused").is_none(),
        "{table}.ID is readable: {notes:?}"
    );
    assert_eq!(
        declared_type(conn, vs_name, table, column),
        VARCHAR_JSON,
        "{table}.{column} stays declared"
    );
    let table_ref = format!("{vs_name}.{table}");
    assert_query_fails(
        conn,
        &format!("SELECT {column} FROM {table_ref}"),
        &[&reason],
    );
    conn.query_columns(&format!("SELECT ID FROM {table_ref}"));
}

/// The schema-level adapterNotes of `vs_name`, decoded from the JSON string Exasol stores. Every
/// schema-level note assertion reads through it, so no test parses that encoding itself.
pub fn schema_notes(
    conn: &mut ExaConn,
    vs_name: &str,
) -> serde_json::Map<String, serde_json::Value> {
    let cols = conn.query_columns(&format!(
        "SELECT ADAPTER_NOTES FROM SYS.EXA_ALL_VIRTUAL_SCHEMAS WHERE SCHEMA_NAME = '{vs_name}'"
    ));
    let raw = cols
        .first()
        .and_then(|col| col.first())
        .and_then(|v| v.as_str())
        .unwrap_or_else(|| panic!("{vs_name} must have ADAPTER_NOTES: {cols:?}"));
    match serde_json::from_str(raw) {
        Ok(serde_json::Value::Object(notes)) => notes,
        Ok(_) => panic!("ADAPTER_NOTES of {vs_name} must be a JSON object: {raw}"),
        Err(e) => panic!("ADAPTER_NOTES of {vs_name} must be JSON ({e}): {raw}"),
    }
}

/// Every `(table, reason)` entry of `SKIPPED_TABLES`, in its recorded order.
pub fn skipped_entries(conn: &mut ExaConn, vs_name: &str) -> Vec<(String, String)> {
    let notes = schema_notes(conn, vs_name);
    notes
        .get("SKIPPED_TABLES")
        .and_then(|entries| entries.as_array())
        .unwrap_or_else(|| {
            panic!("ADAPTER_NOTES of {vs_name} must carry SKIPPED_TABLES: {notes:?}")
        })
        .iter()
        .map(|entry| {
            (
                value_to_string(&entry["table"]),
                value_to_string(&entry["reason"]),
            )
        })
        .collect()
}

/// The reason `SKIPPED_TABLES` records for `table`, or `None` when the table is not skipped.
pub fn skip_reason(conn: &mut ExaConn, vs_name: &str, table: &str) -> Option<String> {
    skipped_entries(conn, vs_name)
        .into_iter()
        .find(|(skipped, _)| skipped == table)
        .map(|(_, reason)| reason)
}

/// The catalog identifier in the `name` member of the identifier note on `table`'s
/// `SYS.EXA_ALL_VIRTUAL_TABLES.ADAPTER_NOTES`, or `None` when the table has no note or no virtual
/// table. Every identifier-note assertion goes through it, so no test parses the note.
pub fn identifier_note(conn: &mut ExaConn, vs_name: &str, table: &str) -> Option<String> {
    identifier_note_json(conn, vs_name, table)?["name"]
        .as_str()
        .map(str::to_string)
}

/// The whole identifier note on `table`, for an assertion on a member other than `name`.
pub fn identifier_note_json(
    conn: &mut ExaConn,
    vs_name: &str,
    table: &str,
) -> Option<serde_json::Value> {
    let notes = conn.query_columns(&format!(
        "SELECT ADAPTER_NOTES FROM SYS.EXA_ALL_VIRTUAL_TABLES \
         WHERE TABLE_SCHEMA = '{vs_name}' AND TABLE_NAME = '{table}'"
    ));
    let note = notes[0].first().filter(|note| !note.is_null())?;
    let note: serde_json::Value = serde_json::from_str(&value_to_string(note))
        .unwrap_or_else(|e| panic!("the identifier note of {vs_name}.{table} must be JSON: {e}"));
    Some(note)
}

pub fn note_of<'a>(
    notes: &'a [(String, serde_json::Value)],
    column: &str,
) -> &'a serde_json::Value {
    &notes
        .iter()
        .find(|(name, _)| name == column)
        .unwrap_or_else(|| panic!("no note for column {column}: {notes:?}"))
        .1
}

/// The column data types of a result and its rows as strings, sorted unless `sql` orders them so
/// two plans of one query compare equal; or, for a failing `sql`, its error class: the text before
/// the rejected value and the relation name an error quotes, which depend on row order and plan
/// shape.
type Outcome = Result<(Vec<serde_json::Value>, Vec<Vec<String>>), String>;

fn comparable_outcome(conn: &mut ExaConn, sql: &str) -> Outcome {
    let resp = conn.try_execute(sql);
    if resp["status"] == "error" {
        let text = error_text(&resp, sql);
        // A CAST Exasol evaluates over the scanned rows fails in a UDF VM, which prefixes the
        // same error message. A scan function that fails in the scan UDF adds its own prefix.
        let text = text.strip_prefix("VM error: ").unwrap_or(&text);
        let text = text
            .strip_prefix("F-UDF-CL-RUST-9001: UDF error: ")
            .unwrap_or(text);
        // Exasol 8 appends `: value <v> is not in [<range>]` to a numeric range error.
        let class = text.split([';', '(']).next().unwrap_or_default();
        let class = class.split(": value ").next().unwrap_or_default();
        return Err(class.trim().to_string());
    }
    let result_set = &resp["responseData"]["results"][0]["resultSet"];
    let types = result_set["columns"]
        .as_array()
        .map(|columns| columns.iter().map(|c| c["dataType"].clone()).collect())
        .unwrap_or_default();
    let columns = conn.fetch_result_columns(result_set);
    let row_count = columns.first().map_or(0, Vec::len);
    let mut rows: Vec<Vec<String>> = (0..row_count)
        .map(|row| {
            columns
                .iter()
                .map(|col| value_to_string(&col[row]))
                .collect()
        })
        .collect();
    if !sql.contains("ORDER BY") {
        rows.sort();
    }
    Ok((types, rows))
}

/// The scan spec's filter key: the scan applies at least one WHERE conjunct.
pub const SCAN_FILTER: &str = r#""filter":""#;
/// The scan spec's join block: the join takes the broadcast plan. Unique to the scan spec, because
/// Exasol's echoed request uses `"type" : "join"` and capabilities use `"JOIN"`.
pub const BROADCAST_JOIN: &str = r#""join":{"#;
/// The alias of a select expression the scan computes; absent when the projection widens to the
/// base row and Exasol computes the expression.
pub const SCAN_ITEM: &str = "_LH_PROJ_";
/// The scan's partial-aggregate columns, which Exasol merges.
pub const PARTIAL: &str = "PARTIAL_";
/// The scan spec key of a scan that aggregates. A `DISTINCT` carries it with no aggregate, so
/// its plan holds no [`PARTIAL`] column.
pub const SCAN_AGGREGATES: &str = r#""aggregates":["#;

/// The path a query must take, read from its one pushdown statement.
#[derive(Clone, Copy, Debug)]
pub enum PathCheck<'a> {
    /// Exasol picks the path, so only the outcome is compared.
    Unchecked,
    /// The statement names the marker.
    Has(&'a str),
    /// The statement never names the marker.
    Lacks(&'a str),
    /// The scan emits partial aggregates that Exasol merges, applying any HAVING there.
    Split,
    /// Exasol computes the query in the single-table wrapper over a raw row scan.
    Wrapper,
    /// The join takes the N-scan fallback over `n` scans instead of the broadcast plan.
    NScan(usize),
    /// The shards of a broadcast join aggregate their joined rows, and Exasol merges them.
    JoinSplit,
    /// A broadcast join emits its joined rows, and Exasol computes the query over them.
    JoinRows,
}

impl PathCheck<'_> {
    /// Whether `plan`, the pushdown statement of `query`, takes this path.
    pub fn holds(self, query: &str, plan: &str) -> bool {
        match self {
            PathCheck::Unchecked => true,
            PathCheck::Has(marker) => plan.contains(marker),
            PathCheck::Lacks(marker) => !plan.contains(marker),
            PathCheck::Split => {
                plan.contains(PARTIAL) && (!query.contains(" HAVING ") || plan.contains(" HAVING "))
            }
            PathCheck::Wrapper => has_n_scan_wrapper(plan, 1) && !plan.contains(PARTIAL),
            PathCheck::NScan(n) => has_n_scan_wrapper(plan, n) && !has_broadcast_join_block(plan),
            PathCheck::JoinSplit => {
                has_broadcast_join_block(plan)
                    && plan.contains(SCAN_AGGREGATES)
                    && (!query.contains(" HAVING ") || plan.contains(" HAVING "))
            }
            PathCheck::JoinRows => {
                has_broadcast_join_block(plan) && !plan.contains(SCAN_AGGREGATES)
            }
        }
    }
}

/// What the native query returns. A case states it, so a query that fails on both sides for a
/// reason the case did not intend, such as a misspelled column, does not pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expect {
    Rows,
    Error,
}

/// `query` names its table `{T}`. Over `vs_table` it must have the outcome it has over
/// `native_table`, which must be `expect`: the same rows or the same error class. Its pushdown
/// must take `path`. Returns what differs.
pub fn native_copy_mismatch(
    conn: &mut ExaConn,
    vs_table: &str,
    native_table: &str,
    query: &str,
    path: PathCheck<'_>,
    expect: Expect,
) -> Option<String> {
    let vs_query = query.replace("{T}", vs_table);
    let actual = comparable_outcome(conn, &vs_query);
    let expected = comparable_outcome(conn, &query.replace("{T}", native_table));
    if expected.is_err() != (expect == Expect::Error) {
        return Some(format!(
            "`{query}`: native must return {expect:?}, got {expected:?}"
        ));
    }
    if actual != expected {
        return Some(format!("`{query}`: got {actual:?}, native {expected:?}"));
    }
    if matches!(path, PathCheck::Unchecked) {
        return None;
    }
    let plan = isolated_pushdown_statement(conn, &vs_query);
    (!path.holds(query, &plan)).then(|| format!("`{query}` must take {path:?}: {plan}"))
}

/// Sessions that one test's independent cases spread over. A case's cost is mostly the wait for
/// Exasol's UDF VMs, so several sessions overlap those waits; past 4 the gain flattens.
const CASE_WORKERS: usize = 4;

/// `check` over every case, each case on one of several sessions that `connect` opens. The cases
/// must be independent: none may change state that another case reads. Results keep case order.
pub fn map_cases<C: Sync, R: Send>(
    cases: &[C],
    connect: impl Fn() -> ExaConn + Sync,
    check: impl Fn(&mut ExaConn, &C) -> R + Sync,
) -> Vec<R> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let workers = CASE_WORKERS.min(cases.len());
    let mut results: Vec<(usize, R)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut conn = connect();
                    let mut done = Vec::new();
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(case) = cases.get(i) else { break };
                        done.push((i, check(&mut conn, case)));
                    }
                    done
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap_or_else(|e| std::panic::resume_unwind(e)))
            .collect()
    });
    results.sort_by_key(|(i, _)| *i);
    results.into_iter().map(|(_, r)| r).collect()
}

/// The failures of [`map_cases`], where a case reports none, one, or several.
pub fn case_failures<C: Sync, F: IntoIterator<Item = String> + Send>(
    cases: &[C],
    connect: impl Fn() -> ExaConn + Sync,
    check: impl Fn(&mut ExaConn, &C) -> F + Sync,
) -> Vec<String> {
    map_cases(cases, connect, check)
        .into_iter()
        .flatten()
        .collect()
}

pub fn value_to_string(v: &serde_json::Value) -> String {
    v.as_str()
        .map(str::to_string)
        .unwrap_or_else(|| v.to_string())
}

/// Every row of `sql` as text, sorted, so a comparison ignores the row order.
pub fn sorted_rows(conn: &mut ExaConn, sql: &str) -> Vec<Vec<String>> {
    let columns = conn.query_columns(sql);
    let mut rows: Vec<Vec<String>> = (0..columns.first().map_or(0, Vec::len))
        .map(|row| columns.iter().map(|c| value_to_string(&c[row])).collect())
        .collect();
    rows.sort();
    rows
}

pub fn nullable_text(v: &serde_json::Value) -> Option<String> {
    (!v.is_null()).then(|| value_to_string(v))
}

pub fn text_column(column: &[serde_json::Value]) -> Vec<Option<String>> {
    column.iter().map(nullable_text).collect()
}

pub fn int_column(column: &[serde_json::Value]) -> Vec<i64> {
    column.iter().map(parse_int).collect()
}

/// `(COLUMN_NAME, COLUMN_IS_NULLABLE)` of the virtual table `table` in column order.
pub fn column_nullability(conn: &mut ExaConn, vs_name: &str, table: &str) -> Vec<(String, String)> {
    let columns = conn.query_columns(&format!(
        "SELECT COLUMN_NAME, CAST(COLUMN_IS_NULLABLE AS VARCHAR(5)) FROM SYS.EXA_ALL_COLUMNS \
         WHERE COLUMN_SCHEMA = '{vs_name}' AND COLUMN_TABLE = '{}' \
         ORDER BY COLUMN_ORDINAL_POSITION",
        table.to_uppercase()
    ));
    columns[0]
        .iter()
        .zip(&columns[1])
        .map(|(name, nullable)| (value_to_string(name), value_to_string(nullable)))
        .collect()
}

/// `(COLUMN_NAME, COLUMN_TYPE)` of one virtual table in column order, the type with its
/// whitespace and character-set suffix removed, so `VARCHAR(2000000) UTF8` reads `VARCHAR(2000000)`.
pub fn declared_types(conn: &mut ExaConn, vs_name: &str, table: &str) -> Vec<(String, String)> {
    let columns = conn.query_columns(&format!(
        "SELECT COLUMN_NAME, COLUMN_TYPE FROM SYS.EXA_ALL_COLUMNS \
         WHERE COLUMN_SCHEMA = '{vs_name}' AND COLUMN_TABLE = '{}' \
         ORDER BY COLUMN_ORDINAL_POSITION",
        table.to_uppercase()
    ));
    let [names, types] = columns.as_slice() else {
        return Vec::new();
    };
    names
        .iter()
        .zip(types)
        .map(|(name, declared)| {
            let declared: String = value_to_string(declared)
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            let declared = declared
                .strip_suffix("UTF8")
                .or_else(|| declared.strip_suffix("ASCII"))
                .unwrap_or(&declared)
                .to_string();
            (value_to_string(name), declared)
        })
        .collect()
}

pub fn declared_type(conn: &mut ExaConn, vs_name: &str, table: &str, column: &str) -> String {
    declared_types(conn, vs_name, table)
        .into_iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(column))
        .map(|(_, declared)| declared)
        .unwrap_or_else(|| panic!("{vs_name}.{table}.{column} has no declared type"))
}

pub const VARCHAR_JSON: &str = "VARCHAR(2000000)";

pub fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// A namespace of this run, `e2e_export_<purpose>_<run id>`: the catalogs and the storage
/// outlive a run, so each run exports into namespaces of its own.
pub fn run_namespace(purpose: &str) -> String {
    static RUN_ID: OnceLock<u128> = OnceLock::new();
    let run_id = RUN_ID.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after the epoch")
            .as_millis()
    });
    format!("e2e_export_{purpose}_{run_id}")
}

/// The row count Exasol reports for the export `sql`.
#[track_caller]
pub fn exported_rows(conn: &mut ExaConn, sql: &str) -> i64 {
    let resp = conn.execute(sql);
    resp["responseData"]["results"][0]["rowCount"]
        .as_i64()
        .unwrap_or_else(|| panic!("expected a rowCount from:\n{sql}\n\nResponse: {resp}"))
}

/// Asserts that `table` holds exactly the rows of `query`, each once. The source rows are
/// distinct, so an equal count and an empty difference in both directions prove it.
#[track_caller]
pub fn assert_holds_rows(conn: &mut ExaConn, table: &str, query: &str, expected: i64) {
    let mut count = |sql: String| conn.query_scalar_i64(&format!("SELECT COUNT(*) FROM ({sql})"));
    assert_eq!(
        count(format!("SELECT * FROM {table}")),
        expected,
        "row count of {table}"
    );
    assert_eq!(
        count(format!("SELECT * FROM {table} MINUS {query}")),
        0,
        "{table} holds rows that {query} does not return"
    );
    assert_eq!(
        count(format!("{query} MINUS SELECT * FROM {table}")),
        0,
        "{table} misses rows that {query} returns"
    );
}

/// The text every row of [`failing_source`] raises when the export reads it.
pub const SOURCE_READ_ERROR: &str = "division by zero";

/// A source over `table`'s `ID` whose every row raises [`SOURCE_READ_ERROR`] when read, so an
/// error without that text proves the export failed before reading the source.
pub fn failing_source(table: &str) -> String {
    format!("(SELECT 1 / (ID - ID) AS X FROM {table})")
}

/// The export script and the CONNECTION an export statement goes through.
#[derive(Clone, Copy)]
pub struct ExportRoute {
    pub script_schema: &'static str,
    pub connection: &'static str,
}

impl ExportRoute {
    pub fn export_into(self, source: &str, tail: &str) -> String {
        format!(
            "EXPORT {source} INTO SCRIPT {}.{EXPORT_SCRIPT_NAME} {tail}",
            self.script_schema
        )
    }

    /// A valid export of `source` into `table` with `options`. The test stacks serve plain
    /// HTTP, so it sets `ALLOW_HTTP = 'true'`.
    pub fn export(self, source: &str, table: &str, options: &str) -> String {
        self.export_into(
            source,
            &format!(
                "WITH CATALOG_CONNECTION = '{}' TABLE_NAME = '{table}' ALLOW_HTTP = 'true' {options}",
                self.connection
            ),
        )
    }
}

/// Direct calls of the writer, which skip the export call.
impl ExportRoute {
    /// A handwritten, unsigned writer spec over one source column `ID`.
    pub fn writer_spec(self, table: &str, mode: &str, export_id: &str) -> serde_json::Value {
        serde_json::json!({
            "connection": self.connection,
            "table": table,
            "export_id": export_id,
            "columns": ["ID"],
            "mode": mode,
            "allow_http": true,
            "partition_by": [],
        })
    }

    /// A `SELECT` that calls the writer with `spec` over the `ID` column of `source`.
    pub fn call_writer(self, spec: &serde_json::Value, source: &str) -> String {
        format!(
            "SELECT {}.{EXPORT_SCRIPT_NAME}('{}', ID) FROM {source}",
            self.script_schema,
            spec.to_string().replace('\'', "''")
        )
    }
}

/// The `secrets` argument of an export whose error has no secret to hide.
pub const NO_SECRETS: &[&str] = &[];

/// The error text of the failing export `sql`, checked to carry none of `secrets`.
#[track_caller]
pub fn export_error(conn: &mut ExaConn, sql: &str, secrets: &[impl AsRef<str>]) -> String {
    let error = query_error(conn, sql);
    for secret in secrets.iter().map(AsRef::as_ref).filter(|s| !s.is_empty()) {
        assert!(!error.contains(secret), "a secret leaked: {error}");
    }
    error
}

/// The error of the export `sql`, asserted to name every one of `fragments`, to carry none of
/// `secrets`, and to come before the export read the source.
#[track_caller]
pub fn assert_refused_before_reading(
    label: &str,
    conn: &mut ExaConn,
    sql: &str,
    fragments: &[&str],
    secrets: &[impl AsRef<str>],
) -> String {
    let error = export_error(conn, sql, secrets);
    assert!(
        fragments.iter().all(|fragment| error.contains(fragment))
            && !error.contains(SOURCE_READ_ERROR),
        "{label}: {sql} must fail before reading the source, naming {fragments:?}: {error}"
    );
    error
}

#[track_caller]
pub fn query_error(conn: &mut ExaConn, sql: &str) -> String {
    error_text(&conn.try_execute(sql), sql)
}

pub fn assert_query_fails(conn: &mut ExaConn, sql: &str, fragments: &[&str]) {
    let error = query_error(conn, sql);
    assert!(
        fragments.iter().all(|f| error.contains(f)),
        "{sql} must fail naming {fragments:?}: {error}"
    );
}

/// Compares each result column of `sql`, as text with NULL as `None`, with `expected`.
pub fn assert_text_columns<C, S>(conn: &mut ExaConn, sql: &str, expected: &[C])
where
    C: AsRef<[Option<S>]>,
    S: AsRef<str>,
{
    let observed: Vec<Vec<Option<String>>> = conn
        .query_columns(sql)
        .iter()
        .map(|column| text_column(column))
        .collect();
    let expected: Vec<Vec<Option<String>>> = expected
        .iter()
        .map(|column| {
            column
                .as_ref()
                .iter()
                .map(|v| v.as_ref().map(|s| s.as_ref().to_string()))
                .collect()
        })
        .collect();
    assert_eq!(observed, expected, "{sql}");
}

/// One column of an all-types table: its exact declared type and what reading it yields.
pub struct TypeCase<'a> {
    column: &'a str,
    declared: &'a str,
    outcome: TypeOutcome<'a>,
}

enum TypeOutcome<'a> {
    Text([Option<&'a str>; 3]),
    Refused(&'a [&'a str]),
}

/// A column whose three `ID`-ordered values read as `values`, as text with NULL as `None`.
pub fn reads<'a>(column: &'a str, declared: &'a str, values: [Option<&'a str>; 3]) -> TypeCase<'a> {
    TypeCase {
        column,
        declared,
        outcome: TypeOutcome::Text(values),
    }
}

/// A column that, read alone, fails naming every fragment.
pub fn refuses<'a>(column: &'a str, declared: &'a str, fragments: &'a [&'a str]) -> TypeCase<'a> {
    TypeCase {
        column,
        declared,
        outcome: TypeOutcome::Refused(fragments),
    }
}

/// The type-coverage check of `specs/testing.md`: `cases` lists every column in declared order, the
/// readable ones are read by one `SELECT ID, ... ORDER BY ID`, and each refused one alone.
pub fn assert_type_matrix(conn: &mut ExaConn, vs_name: &str, table: &str, cases: &[TypeCase]) {
    let declared: Vec<(&str, &str)> = cases.iter().map(|c| (c.column, c.declared)).collect();
    assert_eq!(
        declared_types(conn, vs_name, table),
        pairs(&declared),
        "{vs_name}.{table} declared types"
    );
    let qualified = format!("{vs_name}.{}", table.to_uppercase());
    let (columns, values): (Vec<&str>, Vec<[Option<&str>; 3]>) = cases
        .iter()
        .filter_map(|c| match c.outcome {
            TypeOutcome::Text(values) => Some((c.column, values)),
            TypeOutcome::Refused(_) => None,
        })
        .unzip();
    assert_text_columns(
        conn,
        &format!("SELECT {} FROM {qualified} ORDER BY ID", columns.join(", ")),
        &values,
    );
    for case in cases {
        if let TypeOutcome::Refused(fragments) = case.outcome {
            assert_query_fails(
                conn,
                &format!("SELECT {} FROM {qualified}", case.column),
                fragments,
            );
        }
    }
}

/// `column` holds `DECIMAL_18_0_VALUES_TEXT`, whose text order inverts its numeric order.
pub fn assert_decimal_orders_numerically(
    conn: &mut ExaConn,
    vs_name: &str,
    table: &str,
    column: &str,
) {
    let qualified = format!("{vs_name}.{}", table.to_uppercase());
    for sql in [
        format!("SELECT {column} FROM {qualified} ORDER BY {column} LIMIT 1"),
        format!("SELECT MIN({column}) FROM {qualified}"),
    ] {
        assert_text_columns(conn, &sql, &[[DECIMAL_18_0_VALUES_TEXT[1]]]);
    }
}

pub const NATIVE_COPY: &str = "FILTER_ORACLE.NATIVE_COPY";

/// Copies `table` natively, so a query over the copy is the oracle for the same query over the
/// virtual table.
pub fn create_native_copy(conn: &mut ExaConn, table: &str, columns: &str) {
    copy_natively(conn, &format!("SELECT ID, {columns} FROM {table}"));
}

/// [`create_native_copy`] of every column, for a table without an `ID` column.
pub fn create_full_native_copy(conn: &mut ExaConn, table: &str) {
    copy_natively(conn, &format!("SELECT * FROM {table}"));
}

fn copy_natively(conn: &mut ExaConn, select: &str) {
    conn.execute("CREATE SCHEMA IF NOT EXISTS FILTER_ORACLE");
    conn.execute(&format!(
        "CREATE OR REPLACE TABLE {NATIVE_COPY} AS {select}"
    ));
}

/// A native copy holds the values Exasol reads, so each filter must select the same `ID`s from
/// it as from the virtual `table`. A timestamp column holds only where the declaration keeps
/// every source digit: on 8.x the copy holds millisecond-truncated values, not the source data.
pub fn assert_filters_match_native_copy(
    conn: &mut ExaConn,
    table: &str,
    columns: &str,
    filters: &[&str],
) {
    create_native_copy(conn, table, columns);
    let ids = |conn: &mut ExaConn, from: &str, filter: &str| -> Vec<String> {
        let sql = format!("SELECT TO_CHAR(ID) FROM {from} WHERE {filter} ORDER BY ID");
        conn.query_columns(&sql)
            .first()
            .map(|column| {
                column
                    .iter()
                    .map(|id| id.as_str().unwrap_or_default().to_owned())
                    .collect()
            })
            .unwrap_or_default()
    };
    let failures = case_failures(filters, exa_conn, |conn, filter| {
        let (actual, native) = (ids(conn, table, filter), ids(conn, NATIVE_COPY, filter));
        (actual != native).then(|| {
            format!("WHERE {filter} on {table} selects {actual:?}, native Exasol {native:?}")
        })
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Each query names its table as `{T}`. It must return over the virtual `table` what it returns
/// over a native copy of `columns` ([`native_copy_mismatch`]), whatever path it takes.
pub fn assert_queries_match_native_copy(
    conn: &mut ExaConn,
    table: &str,
    columns: &str,
    queries: &[&str],
) {
    create_native_copy(conn, table, columns);
    assert_no_native_mismatch(table, queries);
}

fn assert_no_native_mismatch(table: &str, queries: &[&str]) {
    let failures = case_failures(queries, exa_conn, |conn, query| {
        native_copy_mismatch(
            conn,
            table,
            NATIVE_COPY,
            query,
            PathCheck::Unchecked,
            Expect::Rows,
        )
    });
    assert!(
        failures.is_empty(),
        "over {table}, {} queries differ from native Exasol:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The engine's alias for a binary column's raw bytes, which a pushed hex-literal comparison names.
const RAW_BYTES_ALIAS_PREFIX: &str = "_LH_BYTES_";

/// Lowercase hex sorts as the bytes do, so every filter, aggregate, and ordering over a binary
/// column must match native Exasol over a copy of its hex text. `variable` columns hold
/// `binary_values` and `fixed` ones `fixed_16_values`.
pub fn assert_binary_columns_match_native_copy(
    conn: &mut ExaConn,
    table: &str,
    variable: &[&str],
    fixed: &[&str],
) {
    let [Some(high), Some(low), _] = FIXED_16_VALUES_TEXT else {
        unreachable!("the first two fixed values are non-NULL")
    };
    let variable_filters = [
        "{c} = '00abff'",
        "{c} <> '00abff'",
        "{c} < 'ff'",
        "{c} <= '00abff'",
        "{c} > '00'",
        "{c} >= '00abff'",
        "{c} IN ('00abff', '01')",
        "{c} BETWEEN '00' AND 'ff'",
        "{c} IS NULL",
        "{c} IS NOT NULL",
        "{c} = '00ABFF'",
        "{c} = '00abf'",
        "{c} LIKE '00%'",
        "NOT ({c} = '00abff')",
        "{c} <> '00' OR ID = 2",
        "LENGTH({c}) = 6",
    ]
    .map(String::from);
    let fixed_filters = [
        format!("{{c}} = '{low}'"),
        format!("{{c}} < '{high}'"),
        "{c} > '11'".to_string(),
        format!("{{c}} IN ('{high}', '11')"),
        format!("{{c}} <> '{high}'"),
        "{c} IS NULL".to_string(),
        "{c} LIKE '11%'".to_string(),
    ];
    let filters: Vec<String> = variable
        .iter()
        .flat_map(|c| variable_filters.iter().map(move |f| f.replace("{c}", c)))
        .chain(
            fixed
                .iter()
                .flat_map(|c| fixed_filters.iter().map(move |f| f.replace("{c}", c))),
        )
        .collect();
    let columns: Vec<&str> = variable.iter().chain(fixed).copied().collect();
    let filters: Vec<&str> = filters.iter().map(String::as_str).collect();
    assert_filters_match_native_copy(conn, table, &columns.join(", "), &filters);

    let queries: Vec<String> = columns
        .iter()
        .flat_map(|column| {
            [
                format!("SELECT MIN({column}), MAX({column}) FROM {{T}}"),
                format!("SELECT TO_CHAR(ID) FROM {{T}} ORDER BY {column} NULLS FIRST, ID"),
            ]
        })
        .collect();
    let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
    assert_no_native_mismatch(table, &queries);
}

/// A lowercase hex `literal` of the column's width compares `column`'s raw bytes, which Parquet
/// statistics prune.
pub fn assert_hex_literal_compares_bytes(
    conn: &mut ExaConn,
    table: &str,
    column: &str,
    literal: &str,
) {
    let filter = format!("{column} = '{literal}'");
    let pushed = explain_virtual_sql(conn, &format!("SELECT ID FROM {table} WHERE {filter}"));
    assert!(
        pushed.contains(&format!("{RAW_BYTES_ALIAS_PREFIX}{column}")),
        "{filter} must compare the raw bytes: {pushed}"
    );
}

/// `binary_values` declares `C_BYTES` as text over bytes that are not valid UTF-8, so reading
/// it fails naming `fragment`.
pub fn assert_binary_values_refused(
    conn: &mut ExaConn,
    vs_name: &str,
    table: &str,
    fragment: &str,
    other_columns: &[(&str, &str)],
) {
    let declared = [
        &[("ID", "DECIMAL(20,0)"), ("C_BYTES", VARCHAR_JSON)],
        other_columns,
    ]
    .concat();
    assert_eq!(declared_types(conn, vs_name, table), pairs(&declared));
    assert_query_fails(
        conn,
        &format!("SELECT C_BYTES FROM {vs_name}.{}", table.to_uppercase()),
        &[fragment],
    );
}

/// Ground truth independent of join pushdown: both tables read un-joined through the VS
/// and joined in-process.
pub fn expected_join_rows(conn: &mut ExaConn, vs_name: &str) -> Vec<(String, String)> {
    join_in_process(
        conn,
        vs_name,
        &format!("O_ORDERDATE >= DATE '{ORDERDATE_LOWER_BOUND}'"),
        |_, _| true,
    )
}

/// Keeps the fact rows for which `keep(custkey, orderdate)` holds, in the test process, so no
/// engine render computes the expected rows.
pub fn expected_join_rows_kept(
    conn: &mut ExaConn,
    vs_name: &str,
    keep: impl Fn(&str, &str) -> bool,
) -> Vec<(String, String)> {
    join_in_process(conn, vs_name, "TRUE", keep)
}

fn join_in_process(
    conn: &mut ExaConn,
    vs_name: &str,
    fact_where: &str,
    keep: impl Fn(&str, &str) -> bool,
) -> Vec<(String, String)> {
    let dim_cols = conn.query_columns(&format!(
        "SELECT C_CUSTKEY, C_NAME FROM {}",
        vs_dim_table(vs_name)
    ));
    assert_eq!(dim_cols.len(), 2, "dim query must return 2 columns");
    let custkey_to_name: HashMap<String, String> = dim_cols[0]
        .iter()
        .zip(dim_cols[1].iter())
        .map(|(k, n)| (value_to_string(k), value_to_string(n)))
        .collect();

    let fact_cols = conn.query_columns(&format!(
        "SELECT O_CUSTKEY, O_ORDERDATE FROM {} WHERE {fact_where}",
        vs_fact_table(vs_name)
    ));
    assert_eq!(fact_cols.len(), 2, "fact query must return 2 columns");

    let mut rows: Vec<(String, String)> = fact_cols[0]
        .iter()
        .zip(fact_cols[1].iter())
        .map(|(custkey, date)| (value_to_string(custkey), value_to_string(date)))
        .filter(|(key, date)| keep(key, date))
        .map(|(key, date)| {
            let name = custkey_to_name
                .get(&key)
                .unwrap_or_else(|| panic!("fact O_CUSTKEY {key} has no matching customer"))
                .clone();
            (name, date)
        })
        .collect();
    rows.sort();
    rows
}

/// The comment Exasol shows for a virtual table; `Value::Null` when it has none.
pub fn table_comment(conn: &mut ExaConn, vs_name: &str, table: &str) -> serde_json::Value {
    let rows = conn.query_columns(&format!(
        "SELECT TABLE_COMMENT FROM SYS.EXA_ALL_TABLES \
         WHERE TABLE_SCHEMA = '{vs_name}' AND TABLE_NAME = '{table}'"
    ));
    assert_eq!(rows[0].len(), 1, "expected one table {vs_name}.{table}");
    rows[0][0].clone()
}

/// The comment Exasol shows for a virtual column; `Value::Null` when it has none.
pub fn column_comment(
    conn: &mut ExaConn,
    vs_name: &str,
    table: &str,
    column: &str,
) -> serde_json::Value {
    let rows = conn.query_columns(&format!(
        "SELECT COLUMN_COMMENT FROM SYS.EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = '{vs_name}' \
         AND COLUMN_TABLE = '{table}' AND COLUMN_NAME = '{column}'"
    ));
    assert_eq!(
        rows[0].len(),
        1,
        "expected one column {vs_name}.{table}.{column}"
    );
    rows[0][0].clone()
}
