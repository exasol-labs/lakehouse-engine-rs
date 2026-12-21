//! E2E tests against a real ADLS Gen2 account, catalogued by a local Lakekeeper,
//! over the static (account key) and vended (SAS) credential arms. Storage is
//! real cloud because Azurite's `dfs` endpoint is incomplete and Lakekeeper's
//! `adls` profile can't address it. The container is created under an Entra ID
//! service principal because the Azure blob crate accepts no account key. Tests
//! share one Exasol provisioning and run with `--test-threads=1`.

mod common;

use common::azure::{self, AzureContainer};
use common::e2e_harness::{
    ADAPTER_SCRIPT_NAME, ExportRoute, SCAN_SCRIPT_NAME, SCHEMA_NAME, SO_UDF_OBJECT_PATH, VsProps,
    assert_decimal_orders_numerically, create_proxied_schema_and_scripts,
    create_schema_and_scripts, create_virtual_schema_with_password, declared_type, exa_conn,
    exa_conn_redacting, explain_virtual_sql, exported_rows, install_slc, parse_int,
    projection_rows, runtime, skipped_entries, upload_so, value_to_string,
};
use common::exasol_ws::{ExaConn, error_text};
use common::lakekeeper::{
    self, AdlsWarehouseProfile, LAKEKEEPER_CATALOG_URI_INTERNAL,
    lakekeeper_adls_connection_password, lakekeeper_connection_password,
    lakekeeper_create_adls_warehouse, lakekeeper_warehouse_storage_profile,
};
use common::lakekeeper_authz::{READER_A, grant_select_on_warehouse, warehouse_id_by_name};
use common::lakekeeper_generic::{create_url_fetch_udfs, ensure_namespace, register_generic_table};
use common::raw_parquet::{encode_parquet, put_object};
use common::seed::{
    E2E_NAMESPACE, E2E_TABLE, SEED_ROWS_SCORE_GT_15, SEED_TOTAL_ROWS, SeedCatalogAuth, SeedStorage,
    decimal_18_0_values, seed_events_table_with_auth,
};
use common::stack::{
    self, CatalogConnectionPassword, build_create_connection_sql, wait_for_exasol, wait_for_url,
};

use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use futures::{FutureExt, TryStreamExt};
use object_store::azure::{MicrosoftAzure, MicrosoftAzureBuilder};
use object_store::path::Path as ObjectStorePath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

const VS_STATIC: &str = "AZ_STATIC_LAKEHOUSE";
const CONN_STATIC: &str = "AZ_STATIC_CATALOG_CREDS";

const VS_VENDED: &str = "AZ_VENDED_LAKEHOUSE";
const CONN_VENDED: &str = "AZ_VENDED_CATALOG_CREDS";

static SETUP_DONE: OnceLock<()> = OnceLock::new();

/// SeaweedFS is deliberately not awaited: this suite's storage is Azure.
fn setup() {
    SETUP_DONE.get_or_init(|| {
        wait_for_exasol();
        lakekeeper::wait_for_keycloak();
        lakekeeper::wait_for_lakekeeper();

        // The warehouse is per-run and owned by `AzureFixture`, not created here.
        lakekeeper::lakekeeper_bootstrap();

        install_slc();
        upload_so();
        let mut conn = exa_conn();
        create_schema_and_scripts(&mut conn);
    });
}

struct AzureArm {
    /// Also the warehouse's `key-prefix`.
    warehouse: String,
    vs: &'static str,
    data_file_paths: Vec<String>,
}

impl AzureArm {
    fn table(&self) -> String {
        format!("{}.{}", self.vs, E2E_TABLE.to_uppercase())
    }
}

/// Hold as a test-function local: `_container`'s `Drop` deletes the container on
/// return or panic, which a static would never run. That is why both arms share
/// one test rather than a `OnceLock`.
struct AzureFixture {
    account_name: String,
    container_name: String,
    vended_arm: AzureArm,
    static_arm: AzureArm,
    vended_password: CatalogConnectionPassword,
    /// Declared last so it drops after every field describing it.
    _container: AzureContainer,
}

impl AzureFixture {
    /// The container comes first because Lakekeeper probes it at warehouse
    /// creation; vended before static so a static failure can't hide vended
    /// evidence. Blocking calls stay outside `rt.block_on`, where they would panic.
    fn provision() -> Self {
        setup();

        // Read before creating anything, so a missing variable leaves no container.
        let account_name = azure::account_name();
        let account_key = azure::account_key();

        let rt = runtime();

        let container_name = azure::per_run_container_name();
        let container = rt
            .block_on(AzureContainer::create(&container_name))
            .unwrap_or_else(|e| panic!("create per-run Azure container '{container_name}': {e:#}"));

        // Fetches a fresh short-lived Keycloak token immediately before each seed.
        let seed_arm = |warehouse: &str| -> Vec<String> {
            let token = lakekeeper::keycloak_client_credentials_token();
            rt.block_on(seed_events_table_with_auth(
                &lakekeeper::catalog_uri_host(),
                warehouse,
                SeedCatalogAuth {
                    token: Some(token),
                    storage: SeedStorage::Adls {
                        account_name: account_name.clone(),
                        account_key: account_key.clone(),
                    },
                },
            ))
            .unwrap_or_else(|e| panic!("seed events into ADLS warehouse '{warehouse}': {e:#}"))
            .data_file_paths
        };

        let vended_warehouse = create_warehouse_and_confirm(&AdlsWarehouseProfile::vended(
            &container_name,
            &account_name,
            &account_key,
        ));
        let vended_paths = seed_arm(&vended_warehouse);
        let mut conn = exa_conn_redacting();
        let vended_password = lakekeeper_connection_password(&vended_warehouse, true);
        create_virtual_schema_with_password(
            &mut conn,
            &VsProps::new(VS_VENDED, E2E_NAMESPACE).with_catalog_conn_name(CONN_VENDED),
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            &vended_password,
        );

        let static_warehouse = create_warehouse_and_confirm(&AdlsWarehouseProfile::static_creds(
            &container_name,
            &account_name,
            &account_key,
        ));
        let static_paths = seed_arm(&static_warehouse);
        // Empty S3 fields make the adapter read this as an Azure CONNECTION.
        let static_password =
            lakekeeper_adls_connection_password(&static_warehouse, &account_name, &account_key);
        create_virtual_schema_with_password(
            &mut conn,
            &VsProps::new(VS_STATIC, E2E_NAMESPACE).with_catalog_conn_name(CONN_STATIC),
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            &static_password,
        );

        Self {
            account_name,
            container_name,
            vended_arm: AzureArm {
                warehouse: vended_warehouse,
                vs: VS_VENDED,
                data_file_paths: vended_paths,
            },
            static_arm: AzureArm {
                warehouse: static_warehouse,
                vs: VS_STATIC,
                data_file_paths: static_paths,
            },
            vended_password,
            _container: container,
        }
    }

    fn abfss_prefix(&self) -> String {
        format!(
            "abfss://{}@{}.dfs.core.windows.net/",
            self.container_name, self.account_name
        )
    }
}

/// A CONNECTION that holds a storage field would let the engine reach the container without ever
/// exercising the vended SAS.
fn assert_vended_only(password: &CatalogConnectionPassword) {
    assert!(
        password.use_vended_credentials,
        "the vended ADLS CONNECTION must request access delegation"
    );
    assert!(
        password.account_name.is_none()
            && password.account_key.is_none()
            && password.sas_token.is_none(),
        "a vended ADLS CONNECTION must carry NO Azure storage field"
    );
    assert!(
        password.endpoint.is_empty()
            && password.region.is_empty()
            && password.access_key.is_empty()
            && password.secret_key.is_empty(),
        "a vended CONNECTION must carry no static S3 storage field either"
    );
}

/// The readback catches a create Lakekeeper silently rejected for overlapping a
/// sibling's storage profile, which would otherwise surface as an opaque seed error.
fn create_warehouse_and_confirm(profile: &AdlsWarehouseProfile) -> String {
    let warehouse = profile.name().to_string();
    lakekeeper_create_adls_warehouse(profile);

    let registered = lakekeeper_warehouse_storage_profile(&warehouse);
    assert_eq!(
        registered["key-prefix"].as_str(),
        Some(warehouse.as_str()),
        "Lakekeeper registered warehouse '{warehouse}' under a different key-prefix than \
         requested: {registered}"
    );
    warehouse
}

fn assert_vs_exists(conn: &mut ExaConn, arm: &AzureArm) {
    let cols = conn.query_columns(&format!(
        "SELECT SCHEMA_NAME FROM SYS.EXA_ALL_VIRTUAL_SCHEMAS WHERE SCHEMA_NAME = '{}'",
        arm.vs
    ));
    assert_eq!(
        cols.first().map(|c| c.len()).unwrap_or(0),
        1,
        "virtual schema {} must exist — its per-run ADLS warehouse '{}' must have been created, \
         seeded, and enumerated",
        arm.vs,
        arm.warehouse
    );
}

fn assert_paths_under_own_prefix(fixture: &AzureFixture, arm: &AzureArm, sibling: &AzureArm) {
    assert!(
        !arm.data_file_paths.is_empty(),
        "the seed must have committed at least one data file to warehouse '{}'",
        arm.warehouse
    );

    let own_prefix = format!("{}{}/", fixture.abfss_prefix(), arm.warehouse);
    let sibling_prefix = format!("{}{}/", fixture.abfss_prefix(), sibling.warehouse);
    for path in &arm.data_file_paths {
        assert!(
            path.starts_with(&own_prefix),
            "every data file seeded into '{}' must live in real Azure storage under that \
             warehouse's own key-prefix {own_prefix}, got: {path}",
            arm.warehouse
        );
        assert!(
            !path.starts_with(&sibling_prefix),
            "no data file of '{}' may sit under sibling warehouse '{}'s prefix {sibling_prefix} \
             — overlapping prefixes would turn the cross-arm row comparison into one arm \
             compared against itself: {path}",
            arm.warehouse,
            sibling.warehouse
        );
    }
}

/// Seed shape: id 1..20, score = 5.0 * id.
fn assert_projection_filter_limit(conn: &mut ExaConn, arm: &AzureArm) {
    let table = arm.table();
    let cols = conn.query_columns(&format!(
        "SELECT id, name, score FROM {table} WHERE score > 15.0 LIMIT 5"
    ));
    assert_eq!(
        cols.len(),
        3,
        "expected 3 columns (id, name, score): {cols:?}"
    );
    assert_eq!(
        cols[0].len(),
        5,
        "LIMIT 5 must return exactly 5 rows: {cols:?}"
    );
    for score in &cols[2] {
        let s = score
            .as_f64()
            .or_else(|| score.as_str().and_then(|v| v.parse().ok()))
            .unwrap_or_else(|| panic!("score not numeric: {score:?}"));
        assert!(s > 15.0, "filter violated over {table}: score {s} <= 15.0");
    }
    let ids: Vec<i64> = cols[0].iter().map(parse_int).collect();
    assert!(
        ids.iter().all(|&id| id >= 4),
        "id < 4 appeared over {table} (its score would be <= 15): {ids:?}"
    );

    let filtered = conn.query_row_count(&format!("SELECT id FROM {table} WHERE score > 15.0"));
    assert_eq!(
        filtered, SEED_ROWS_SCORE_GT_15 as i64,
        "WHERE score > 15.0 over {table} must return {SEED_ROWS_SCORE_GT_15} rows, got {filtered}"
    );
    let total = conn.query_row_count(&format!("SELECT id FROM {table}"));
    assert_eq!(
        total, SEED_TOTAL_ROWS as i64,
        "ADLS warehouse '{}' must hold {SEED_TOTAL_ROWS} seeded rows, got {total}",
        arm.warehouse
    );
}

fn azure_direct_events_batch(ids: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("EVENT_ID", DataType::Int64, false),
        Field::new("NAME", DataType::Utf8, true),
        Field::new("SCORE", DataType::Float64, true),
        Field::new("AMOUNT", DataType::Decimal128(18, 0), true),
    ]));
    let names: Vec<String> = ids.iter().map(|id| format!("event-{id}")).collect();
    let scores: Vec<f64> = ids.iter().map(|&id| id as f64 * 1.5).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names)),
            Arc::new(Float64Array::from(scores)),
            decimal_18_0_values().slice(0, ids.len()),
        ],
    )
    .expect("azure direct-storage events batch construction is infallible")
}

/// The run's container, signed with the account key.
fn azure_store(container: &str, account: &str, key: &str) -> MicrosoftAzure {
    MicrosoftAzureBuilder::new()
        .with_account(account)
        .with_container_name(container)
        .with_access_key(key)
        .build()
        .unwrap_or_else(|e| panic!("configure Azure object store for container {container}: {e}"))
}

fn write_azure_parquet_fixture(
    container: &str,
    account: &str,
    key: &str,
    path: &str,
    batch: RecordBatch,
) {
    let store = azure_store(container, account, key);
    runtime().block_on(async {
        store
            .put(
                &ObjectStorePath::from(path),
                PutPayload::from(encode_parquet(&batch)),
            )
            .await
            .unwrap_or_else(|e| panic!("PUT Azure raw-Parquet fixture at {path}: {e}"));
    });
}

/// Scenario: In-range Decimal128 maps to a precise Exasol DECIMAL
#[test]
fn azure_static_and_vended_creds_end_to_end() {
    // Vended-arm assertions run first so a static-arm regression cannot mask the
    // vended proof (its CONNECTION carries no account name/key).
    let fixture = AzureFixture::provision();
    let mut conn = exa_conn_redacting();

    assert_vended_only(&fixture.vended_password);

    let vended_profile = lakekeeper_warehouse_storage_profile(&fixture.vended_arm.warehouse);
    assert_eq!(
        vended_profile["sas-enabled"].as_bool(),
        Some(true),
        "the vended warehouse's sas-enabled must be true — Lakekeeper vends a SAS only under \
         delegation, and this arm's scan has no other credential: {vended_profile}"
    );
    assert_eq!(
        vended_profile["filesystem"].as_str(),
        Some(fixture.container_name.as_str()),
        "the vended warehouse must sit on the same run container as its static sibling: \
         {vended_profile}"
    );

    assert_vs_exists(&mut conn, &fixture.vended_arm);
    assert_paths_under_own_prefix(&fixture, &fixture.vended_arm, &fixture.static_arm);

    assert_projection_filter_limit(&mut conn, &fixture.vended_arm);

    for script in [ADAPTER_SCRIPT_NAME, SCAN_SCRIPT_NAME] {
        let resp = conn.execute(&format!(
            "SELECT SCRIPT_TEXT FROM EXA_ALL_SCRIPTS \
             WHERE SCRIPT_NAME = '{script}' AND SCRIPT_SCHEMA = '{SCHEMA_NAME}'"
        ));
        let body = resp["responseData"]["results"][0]["resultSet"]["data"][0][0]
            .as_str()
            .unwrap_or("")
            .to_string();
        assert!(
            body.contains(SO_UDF_OBJECT_PATH),
            "shared script {SCHEMA_NAME}.{script} must reference the shared BucketFS object \
             {SO_UDF_OBJECT_PATH}: {body}"
        );
    }
    for arm in [&fixture.vended_arm, &fixture.static_arm] {
        let cols = conn.query_columns(&format!(
            "SELECT ADAPTER_SCRIPT_SCHEMA || '.' || ADAPTER_SCRIPT_NAME \
             FROM SYS.EXA_ALL_VIRTUAL_SCHEMAS WHERE SCHEMA_NAME = '{}'",
            arm.vs
        ));
        let adapter = cols
            .first()
            .and_then(|c| c.first())
            .and_then(|v| v.as_str())
            .unwrap_or_else(|| panic!("virtual schema {} must report its adapter script", arm.vs));
        assert!(
            adapter.to_uppercase().contains(&SCHEMA_NAME.to_uppercase())
                && adapter
                    .to_uppercase()
                    .contains(&ADAPTER_SCRIPT_NAME.to_uppercase()),
            "VS {} must be created USING the shared adapter script \
             {SCHEMA_NAME}.{ADAPTER_SCRIPT_NAME}, got: {adapter}",
            arm.vs
        );
    }

    assert_vs_exists(&mut conn, &fixture.static_arm);

    let static_profile = lakekeeper_warehouse_storage_profile(&fixture.static_arm.warehouse);
    assert_eq!(
        static_profile["type"].as_str(),
        Some("adls"),
        "storage profile type must be adls: {static_profile}"
    );
    assert_eq!(
        static_profile["account-name"].as_str(),
        Some(fixture.account_name.as_str()),
        "storage profile account-name must be the configured account: {static_profile}"
    );
    assert_eq!(
        static_profile["filesystem"].as_str(),
        Some(fixture.container_name.as_str()),
        "storage profile filesystem must be the run's own container: {static_profile}"
    );
    assert_eq!(
        static_profile["key-prefix"].as_str(),
        Some(fixture.static_arm.warehouse.as_str()),
        "storage profile key-prefix must be the warehouse name: {static_profile}"
    );
    assert_eq!(
        static_profile["sas-enabled"].as_bool(),
        Some(false),
        "storage profile sas-enabled must be false — a SAS-vending static warehouse would let \
         this arm's scan succeed without ever exercising the account key under test, even with \
         a SAS-vending sibling sharing the container: {static_profile}"
    );

    assert_paths_under_own_prefix(&fixture, &fixture.static_arm, &fixture.vended_arm);
    assert_projection_filter_limit(&mut conn, &fixture.static_arm);

    let vended_rows = projection_rows(&mut conn, &fixture.vended_arm.table());
    let static_rows = projection_rows(&mut conn, &fixture.static_arm.table());
    assert_eq!(
        vended_rows, static_rows,
        "the vended-SAS scan must return exactly the rows the account-key scan returns — both \
         warehouses carry the same deterministic 20-row seed"
    );
    assert_eq!(
        vended_rows.len(),
        SEED_TOTAL_ROWS,
        "the ordered cross-arm projection must cover all {SEED_TOTAL_ROWS} seeded rows"
    );

    direct_storage_over_adls_returns_correct_rows(&mut conn, &fixture);
    adls_reads_tunnel_through_the_https_proxy(&mut conn, &fixture);
}

/// Scenario: HTTPS endpoints are reached through a CONNECT tunnel
fn adls_reads_tunnel_through_the_https_proxy(conn: &mut ExaConn, fixture: &AzureFixture) {
    const PROXY_VS: &str = "AZ_PROXY_VS";
    let proxy_url = stack::proxy_url_internal();
    let proxy = [("HTTPS_PROXY", proxy_url.as_str())];
    create_proxied_schema_and_scripts(conn, stack::PROXY_ADAPTER_SCHEMA, &proxy, &proxy, &[]);
    let since = stack::proxy_log_mark();
    create_virtual_schema_with_password(
        conn,
        &VsProps::new(PROXY_VS, "")
            .proxied("AZ_PROXY_CREDS")
            .with_catalog_kind("DIRECT_STORAGE"),
        &format!(
            "abfss://{}@{}.dfs.core.windows.net/direct",
            fixture.container_name, fixture.account_name
        ),
        &CatalogConnectionPassword {
            account_name: Some(fixture.account_name.clone()),
            account_key: Some(azure::account_key()),
            ..Default::default()
        },
    );
    assert_eq!(
        conn.query_row_count(&format!("SELECT EVENT_ID FROM {PROXY_VS}.EVENTS")),
        4
    );
    let tunnel = format!("CONNECT {}.", fixture.account_name);
    let log = stack::proxy_log_since(&since);
    assert!(
        log.lines()
            .any(|line| line.contains(&tunnel) && line.contains(".core.windows.net:443")),
        "no CONNECT tunnel to the ADLS account: {log}"
    );
}

/// Runs inside [`azure_static_and_vended_creds_end_to_end`] to share its container guard.
fn direct_storage_over_adls_returns_correct_rows(conn: &mut ExaConn, fixture: &AzureFixture) {
    let account_key = azure::account_key();
    write_azure_parquet_fixture(
        &fixture.container_name,
        &fixture.account_name,
        &account_key,
        "direct/events/file1.parquet",
        azure_direct_events_batch(&[1, 2]),
    );
    write_azure_parquet_fixture(
        &fixture.container_name,
        &fixture.account_name,
        &account_key,
        "direct/events/file2.parquet",
        azure_direct_events_batch(&[3, 4]),
    );

    let direct_vs = "AZ_DIRECT_STORAGE_VS";
    let direct_address = format!(
        "abfss://{}@{}.dfs.core.windows.net/direct",
        fixture.container_name, fixture.account_name
    );
    let direct_password = CatalogConnectionPassword {
        account_name: Some(fixture.account_name.clone()),
        account_key: Some(account_key.clone()),
        ..Default::default()
    };
    create_virtual_schema_with_password(
        conn,
        &VsProps::new(direct_vs, "")
            .with_catalog_conn_name("AZ_DIRECT_STORAGE_CREDS")
            .with_catalog_kind("DIRECT_STORAGE"),
        &direct_address,
        &direct_password,
    );

    let tables = conn.query_columns(&format!(
        "SELECT TABLE_NAME FROM SYS.EXA_ALL_TABLES WHERE TABLE_SCHEMA = '{direct_vs}'"
    ));
    let table_names: Vec<String> = tables
        .first()
        .map(|col| col.iter().map(value_to_string).collect())
        .unwrap_or_default();
    assert_eq!(
        table_names,
        vec!["EVENTS".to_string()],
        "a single first-level directory under the direct-storage base path must declare \
         exactly one table named EVENTS: {table_names:?}"
    );

    let direct_cols = conn.query_columns(&format!(
        "SELECT EVENT_ID, NAME FROM {direct_vs}.EVENTS WHERE EVENT_ID > 2 ORDER BY EVENT_ID"
    ));
    let ids: Vec<i64> = direct_cols[0].iter().map(parse_int).collect();
    let names: Vec<String> = direct_cols[1].iter().map(value_to_string).collect();
    assert_eq!(
        ids,
        vec![3, 4],
        "the two-file EVENTS directory must fold and return rows from both files: {ids:?}"
    );
    assert_eq!(names, vec!["event-3".to_string(), "event-4".to_string()]);
    assert_eq!(
        declared_type(conn, direct_vs, "EVENTS", "AMOUNT"),
        "DECIMAL(18,0)"
    );
    assert_decimal_orders_numerically(conn, direct_vs, "EVENTS", "AMOUNT");

    let explained = explain_virtual_sql(conn, &format!("SELECT EVENT_ID FROM {direct_vs}.EVENTS"));
    assert!(
        !explained.contains(&account_key),
        "EXPLAIN VIRTUAL output must never leak the Azure account key"
    );
}

const VS_SAS: &str = "AZ_SAS_LAKEHOUSE";
const CONN_SAS: &str = "AZ_SAS_CATALOG_CREDS";
const CONN_S3_ON_ADLS: &str = "AZ_S3_KEYS_CATALOG_CREDS";
const EXPORT_SOURCE: &str = "AZ_EXPORT_E2E.SRC_ROWS";
const EXPORT_SOURCE_ROWS: i64 = 500;

/// Scenario: Static and vended credentials write a table on ADLS Gen2
/// Scenario: A table location the CONNECTION's storage cannot address is refused
#[test]
fn azure_export_writes_and_appends_with_account_key_sas_and_vended_credentials() {
    let fixture = AzureFixture::provision();
    assert_vended_only(&fixture.vended_password);
    let mut conn = exa_conn_redacting();
    conn.execute("CREATE SCHEMA IF NOT EXISTS AZ_EXPORT_E2E");
    conn.execute(&format!(
        "CREATE OR REPLACE TABLE {EXPORT_SOURCE} AS SELECT \
           CAST(LEVEL AS DECIMAL(9,0)) AS ID, CAST('v' || LEVEL AS VARCHAR(100)) AS LABEL \
         FROM DUAL CONNECT BY LEVEL <= {EXPORT_SOURCE_ROWS}"
    ));
    // A service SAS of the run's container, so the CONNECTION holds no account key.
    let sas_password = CatalogConnectionPassword {
        account_key: None,
        sas_token: Some(azure::container_sas(
            &fixture.account_name,
            &azure::account_key(),
            &fixture.container_name,
        )),
        ..lakekeeper_adls_connection_password(
            &fixture.static_arm.warehouse,
            &fixture.account_name,
            &azure::account_key(),
        )
    };
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(VS_SAS, E2E_NAMESPACE).with_catalog_conn_name(CONN_SAS),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &sas_password,
    );
    let arms = [
        (CONN_STATIC, VS_STATIC, "exported_by_key", ""),
        (CONN_SAS, VS_SAS, "exported_by_sas", ""),
        (
            CONN_VENDED,
            VS_VENDED,
            "exported_vended",
            "SINGLE_COMMIT = 'true'",
        ),
    ];

    for (connection, _, table, options) in arms {
        let route = ExportRoute {
            script_schema: SCHEMA_NAME,
            connection,
        };
        let sql = route.export(EXPORT_SOURCE, &format!("{E2E_NAMESPACE}.{table}"), options);
        for pass in ["create", "append"] {
            assert_eq!(
                exported_rows(&mut conn, &sql),
                EXPORT_SOURCE_ROWS,
                "{connection} {pass}"
            );
        }
    }

    // Static S3 keys address only `s3://` and `s3a://`, so the ADLS warehouse's `abfss://`
    // location is refused before the writer configures any storage.
    conn.execute(&build_create_connection_sql(
        CONN_S3_ON_ADLS,
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &lakekeeper_connection_password(&fixture.static_arm.warehouse, false),
    ));
    for options in ["", "SINGLE_COMMIT = 'true'"] {
        let table = format!("{E2E_NAMESPACE}.exported_by_s3_keys");
        let route = ExportRoute {
            script_schema: SCHEMA_NAME,
            connection: CONN_S3_ON_ADLS,
        };
        let error = error_text(
            &conn.try_execute(&route.export(EXPORT_SOURCE, &table, options)),
            "EXPORT through S3 keys into ADLS",
        );
        assert!(
            error.contains(&format!("table {table} has the location abfss://"))
                && error.contains("whose scheme abfss the CONNECTION's S3 storage cannot address"),
            "{options}: {error}"
        );
        let location = error
            .split_once("has the location ")
            .and_then(|(_, rest)| rest.split_once(", whose"))
            .map(|(location, _)| location)
            .unwrap_or_else(|| panic!("{options}: no table location in {error}"));
        let data_files = azure_objects_under(&fixture, &format!("{location}/data/"));
        assert!(
            data_files.is_empty(),
            "{options}: no data file may be written: {data_files:?}"
        );
    }

    for (connection, vs, table, _) in arms {
        conn.execute(&format!("ALTER VIRTUAL SCHEMA {vs} REFRESH"));
        let rows = conn.query_columns(&format!(
            "SELECT COUNT(*), COUNT(DISTINCT ID), SUM(ID) FROM {vs}.{}",
            table.to_uppercase()
        ));
        let counts: Vec<String> = rows
            .iter()
            .map(|column| value_to_string(&column[0]))
            .collect();
        let n = EXPORT_SOURCE_ROWS;
        assert_eq!(
            counts,
            [
                (2 * n).to_string(),
                n.to_string(),
                (n * (n + 1)).to_string()
            ],
            "{connection}: every source row must read back twice"
        );
    }
}

/// The objects under the `abfss://` prefix `location` in the run's container.
fn azure_objects_under(fixture: &AzureFixture, location: &str) -> Vec<String> {
    let key = location
        .strip_prefix(&fixture.abfss_prefix())
        .unwrap_or_else(|| panic!("{location} lies outside the run's container"));
    let store = azure_store(
        &fixture.container_name,
        &fixture.account_name,
        &azure::account_key(),
    );
    runtime().block_on(async {
        store
            .list(Some(&ObjectStorePath::from(key)))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("list Azure objects under {location}: {e}"))
    })
}

#[test]
fn azure_container_guard_deletes_on_panic() {
    // `FutureExt::catch_unwind`, not `std::panic::catch_unwind`: a nested
    // `Handle::block_on` in a sync closure would itself panic.
    let container_name = azure::per_run_container_name();

    let rt = runtime();

    let outcome = rt.block_on(
        std::panic::AssertUnwindSafe(async {
            let _container = AzureContainer::create(&container_name)
                .await
                .unwrap_or_else(|e| {
                    panic!("create per-run Azure container '{container_name}': {e:#}")
                });
            panic!(
                "deliberate panic to exercise the container guard's Drop-while-unwinding path, \
                 nested inside rt.block_on"
            );
        })
        .catch_unwind(),
    );

    assert!(
        outcome.is_err(),
        "the inner async block must have panicked — that panic is what this test exercises \
         the guard's cleanup against"
    );

    let exists = rt
        .block_on(azure::container_exists(&container_name))
        .unwrap_or_else(|e| panic!("check container '{container_name}' existence: {e:#}"));
    assert!(
        !exists,
        "container '{container_name}' must have been deleted by the guard's Drop while \
         unwinding from the panic inside rt.block_on — it still exists"
    );
}

#[test]
fn azure_suite_fails_when_stack_unavailable() {
    let result = std::panic::catch_unwind(|| {
        wait_for_url("http://127.0.0.1:1/health", Duration::from_secs(2));
    });
    assert!(
        result.is_err(),
        "a readiness wait against an unreachable stack must panic (fail), never return Ok (skip)"
    );
}

#[test]
fn azure_credentials_never_appear_in_output() {
    const SENTINEL_ACCOUNT_NAME: &str = "azdummyaccountnamesentinel";
    const SENTINEL_ACCOUNT_KEY: &str = "AZ_DUMMY_ACCOUNT_KEY_SENTINEL";

    wait_for_exasol();
    let mut conn = exa_conn_redacting();

    let sentinel_password = CatalogConnectionPassword {
        warehouse: "az_redaction_probe".to_string(),
        use_vended_credentials: false,
        account_name: Some(SENTINEL_ACCOUNT_NAME.to_string()),
        account_key: Some(SENTINEL_ACCOUNT_KEY.to_string()),
        ..Default::default()
    };
    let base_sql = build_create_connection_sql(
        "AZ_REDACTION_PROBE",
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &sentinel_password,
    );
    let failing_sql = format!("{base_sql} THIS_TRAILING_TOKEN_MAKES_THE_STATEMENT_INVALID");

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        conn.execute(&failing_sql);
    }));
    let payload = match result {
        Ok(_) => panic!("expected execute() to fail on the malformed credential-bearing DDL"),
        Err(p) => p,
    };
    let panic_msg = stack::panic_payload_message(&*payload).unwrap_or_default();

    assert!(
        !panic_msg.is_empty(),
        "expected a string panic payload from the failed redacting execute()"
    );
    assert!(
        !panic_msg.contains(&failing_sql),
        "redacting execute() failure must not echo the SQL text: {panic_msg}"
    );
    assert!(
        !panic_msg.contains(SENTINEL_ACCOUNT_NAME) && !panic_msg.contains(SENTINEL_ACCOUNT_KEY),
        "redacting execute() failure must not leak either sentinel credential value: {panic_msg}"
    );
}

const WORKSPACE_GITIGNORE: &str = include_str!("../../../.gitignore");

const TEST_ENV_EXAMPLE: &str = include_str!("../../../test.env.example");

#[test]
fn azure_local_credential_file_is_gitignored() {
    assert!(
        WORKSPACE_GITIGNORE
            .lines()
            .any(|line| line.trim() == "test.env"),
        ".gitignore must list test.env, so a filled-in credential file is never committable"
    );

    for var in [
        "AZURE_STORAGE_ACCOUNT_NAME",
        "AZURE_STORAGE_ACCOUNT_KEY",
        "AZURE_TENANT_ID",
        "AZURE_CLIENT_ID",
        "AZURE_CLIENT_SECRET",
    ] {
        assert!(
            TEST_ENV_EXAMPLE.contains(&format!("{var}=placeholder")),
            "test.env.example must name {var} and carry only the placeholder sentinel, never a \
             real credential value"
        );
    }
}

const WORKSPACE_MAKEFILE: &str = include_str!("../../../Makefile");

#[test]
fn azure_make_target_rebuilds_so_and_runs_serially() {
    let target_start = WORKSPACE_MAKEFILE
        .find("test-e2e-azure:")
        .expect("Makefile must define a test-e2e-azure target");
    let after_target = &WORKSPACE_MAKEFILE[target_start..];
    let target_line_end = after_target.find('\n').unwrap_or(after_target.len());
    let target_line = &after_target[..target_line_end];
    assert!(
        target_line.contains("cross-udf-build"),
        "test-e2e-azure must prerequisite cross-udf-build, so a stale .so never gates the \
         suite: {target_line}"
    );

    let rest = &after_target[target_line_end..];
    let recipe_end = rest.find("\n\n").unwrap_or(rest.len());
    let recipe = &rest[..recipe_end];

    assert!(
        recipe
            .lines()
            .any(|line| line.contains("test.env") && line.contains("cargo test")),
        "the test.env sourcing and the cargo test invocation must share one recipe line: {recipe}"
    );
    assert!(
        recipe.contains("--test-threads=1"),
        "the recipe must pass --test-threads=1, because all azure-e2e tests share one Exasol \
         provisioning: {recipe}"
    );
}

const FILES_NAMESPACE: &str = "az_files";
const FILES_UDFS: &str = "AZ_FILE_UDFS";
const NESTED_FILE: &str = "scans/2026/a.pdf";
const NESTED_FILE_BODY: &str = "the bytes of a nested scan";

/// Scenario: An ADLS file table read with an account key gets a URL for each blob
/// Scenario: An ADLS file table read with the CONNECTION's SAS is refused
#[test]
fn adls_file_url_signed_with_an_account_key_reads_one_blob_and_a_connection_sas_is_refused() {
    let fixture = AzureFixture::provision();
    let warehouse = &fixture.static_arm.warehouse;
    let namespace = "az_files_static";
    ensure_namespace(warehouse, &[namespace]);
    let base = register_generic_table(warehouse, &[namespace], "docs", "pdf", None);
    let key = base
        .strip_prefix(&fixture.abfss_prefix())
        .unwrap_or_else(|| panic!("{base} lies outside the run's container"))
        .trim_end_matches('/');
    let account_key = azure::account_key();
    let store = azure_store(&fixture.container_name, &fixture.account_name, &account_key);
    for (file, body) in [("a.pdf", "the bytes of a"), ("b.pdf", "the bytes of b")] {
        runtime()
            .block_on(put_object(&store, &format!("{key}/{file}"), body.into()))
            .unwrap_or_else(|e| panic!("upload {file}: {e:#}"));
    }
    let key_password =
        lakekeeper_adls_connection_password(warehouse, &fixture.account_name, &account_key);
    let sas_password = CatalogConnectionPassword {
        account_key: None,
        sas_token: Some(azure::container_sas(
            &fixture.account_name,
            &account_key,
            &fixture.container_name,
        )),
        ..key_password.clone()
    };
    let mut conn = exa_conn_redacting();
    let create_vs = |conn: &mut ExaConn, vs: &str, password: &CatalogConnectionPassword| {
        let conn_name = format!("{vs}_CREDS");
        let props = VsProps::new(vs, namespace)
            .with_catalog_conn_name(&conn_name)
            .with_catalog_kind("LAKEKEEPER");
        create_virtual_schema_with_password(
            conn,
            &props,
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            password,
        );
    };

    create_vs(&mut conn, "AZ_FILES_KEY", &key_password);
    let rows =
        conn.query_columns("SELECT FILE_URL FROM AZ_FILES_KEY.DOCS WHERE FILE_PATH = 'a.pdf'");
    let url = reqwest::Url::parse(&value_to_string(&rows[0][0])).expect("FILE_URL is a URL");
    let blob = |file: &str| {
        format!(
            "https://{}.blob.core.windows.net/{}/{key}/{file}",
            fixture.account_name, fixture.container_name
        )
    };
    assert_eq!(url.as_str().split('?').next(), Some(blob("a.pdf").as_str()));
    let param = |name: &str| {
        url.query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    };
    assert_eq!(
        (param("sr").as_deref(), param("sp").as_deref()),
        (Some("b"), Some("r"))
    );
    let expiry = chrono::DateTime::parse_from_rfc3339(&param("se").expect("the SAS expires"))
        .expect("the SAS expiry is a timestamp");
    let lifetime = expiry
        .signed_duration_since(chrono::Utc::now())
        .num_seconds();
    assert!(
        (3_500..=3_600).contains(&lifetime),
        "signed for one hour: {lifetime} s"
    );
    let get = |url: &str| reqwest::blocking::get(url).expect("GET of FILE_URL");
    let a = get(url.as_str());
    assert_eq!(a.status(), 200);
    assert_eq!(a.text().unwrap(), "the bytes of a");
    let b = get(&format!(
        "{}?{}",
        blob("b.pdf"),
        url.query().unwrap_or_default()
    ));
    assert_eq!(b.status(), 403, "the SAS reads its one blob only");

    let reason =
        "a file table on ADLS needs an account key or vended credentials in the CONNECTION";
    create_vs(&mut conn, "AZ_FILES_SAS", &sas_password);
    let skipped = skipped_entries(&mut conn, "AZ_FILES_SAS");
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    assert_eq!(skipped[0].0, format!("{namespace}.docs"));
    assert!(skipped[0].1.contains(reason), "{}", skipped[0].1);
    assert!(!skipped[0].1.contains("sig="), "the reason holds the SAS");

    // Listed with the account key, then queried after the CONNECTION switched to a SAS.
    conn.execute(
        &build_create_connection_sql(
            "AZ_FILES_KEY_CREDS",
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            &sas_password,
        )
        .replacen("CREATE OR REPLACE CONNECTION", "ALTER CONNECTION", 1),
    );
    let sql = "SELECT FILE_URL FROM AZ_FILES_KEY.DOCS";
    let message = error_text(&conn.try_execute(sql), sql);
    for part in [reason, &format!("{namespace}.docs")] {
        assert!(message.contains(part), "must state {part}: {message}");
    }
    assert!(!message.contains("sig="), "the error holds the SAS");
}

/// Scenario: An ADLS file table's URL carries the vended SAS
/// Scenario: An ADLS file table whose SAS permits writes is refused
#[test]
fn adls_file_url_carries_a_read_only_sas_and_a_writable_one_is_refused() {
    let fixture = AzureFixture::provision();
    let warehouse = &fixture.vended_arm.warehouse;
    ensure_namespace(warehouse, &[FILES_NAMESPACE]);
    let base = register_generic_table(warehouse, &[FILES_NAMESPACE], "docs", "pdf", None);
    let key = base
        .strip_prefix(&fixture.abfss_prefix())
        .unwrap_or_else(|| panic!("{base} lies outside the run's container"))
        .trim_end_matches('/');
    let store = azure_store(
        &fixture.container_name,
        &fixture.account_name,
        &azure::account_key(),
    );
    runtime()
        .block_on(put_object(
            &store,
            &format!("{key}/{NESTED_FILE}"),
            bytes::Bytes::from_static(NESTED_FILE_BODY.as_bytes()),
        ))
        .unwrap_or_else(|e| panic!("upload {NESTED_FILE}: {e:#}"));
    // `READER_A` holds only `select` on the vended warehouse; the fixture's principal writes.
    grant_select_on_warehouse(&READER_A, &warehouse_id_by_name(warehouse));
    let reader = CatalogConnectionPassword {
        client_id: Some(READER_A.client_id.to_string()),
        client_secret: Some(READER_A.client_secret.to_string()),
        ..fixture.vended_password.clone()
    };
    let mut conn = exa_conn_redacting();
    let create_vs = |conn: &mut ExaConn, vs: &str, password: &CatalogConnectionPassword| {
        let conn_name = format!("{vs}_CREDS");
        let props = VsProps::new(vs, FILES_NAMESPACE)
            .with_catalog_conn_name(&conn_name)
            .with_catalog_kind("LAKEKEEPER");
        create_virtual_schema_with_password(
            conn,
            &props,
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            password,
        );
    };
    create_url_fetch_udfs(&mut conn, FILES_UDFS);
    create_vs(&mut conn, "AZ_FILES_READER", &reader);

    let rows = conn.query_columns(&format!(
        "SELECT FILE_URL, {FILES_UDFS}.FETCH_TEXT(FILE_URL) FROM AZ_FILES_READER.DOCS \
         WHERE FILE_PATH = '{NESTED_FILE}'"
    ));
    let url = value_to_string(&rows[0][0]);
    let object = format!(
        "https://{}.blob.core.windows.net/{}/{key}/{NESTED_FILE}?",
        fixture.account_name, fixture.container_name
    );
    assert!(
        url.starts_with(&object),
        "FILE_URL is the blob URL of the object"
    );
    let permissions = reqwest::Url::parse(&url)
        .expect("FILE_URL is a URL")
        .query_pairs()
        .find(|(name, _)| name == "sp")
        .map(|(_, value)| value.into_owned())
        .expect("the vended SAS states its permissions");
    assert!(
        !permissions.is_empty() && permissions.chars().all(|c| matches!(c, 'r' | 'l')),
        "a select-only principal is vended a read and list SAS: {permissions}"
    );
    assert_eq!(value_to_string(&rows[1][0]), NESTED_FILE_BODY);

    let reason = "permits more than read and list";
    create_vs(&mut conn, "AZ_FILES_OPERATOR", &fixture.vended_password);
    let skipped = skipped_entries(&mut conn, "AZ_FILES_OPERATOR");
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    assert_eq!(skipped[0].0, format!("{FILES_NAMESPACE}.docs"));
    for part in [reason, "read-only Lakekeeper principal"] {
        assert!(
            skipped[0].1.contains(part),
            "must state {part}: {}",
            skipped[0].1
        );
    }
    assert!(!skipped[0].1.contains("sig="), "the reason holds the SAS");

    // Listed under the reader, then queried after its CONNECTION gained the operator's writes.
    conn.execute(
        &build_create_connection_sql(
            "AZ_FILES_READER_CREDS",
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            &fixture.vended_password,
        )
        .replacen("CREATE OR REPLACE CONNECTION", "ALTER CONNECTION", 1),
    );
    let sql = "SELECT FILE_URL FROM AZ_FILES_READER.DOCS";
    let message = error_text(&conn.try_execute(sql), sql);
    for part in [reason, &format!("{FILES_NAMESPACE}.docs")] {
        assert!(message.contains(part), "must state {part}: {message}");
    }
    assert!(!message.contains("sig="), "the error holds the SAS");
}
