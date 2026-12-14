//! All tests share one virtual schema, so they must run serially (`--test-threads=1`).
//! The OSS Unity Catalog server has authorization disabled and vends no S3 endpoint, so the
//! CONNECTION carries no catalog-auth field but does carry SeaweedFS's endpoint and static keys.

mod common;

use common::e2e_harness::{
    SCAN_SCRIPT_NAME, VARCHAR_JSON, VsProps, assert_binary_columns_match_native_copy,
    assert_decimal_orders_numerically, assert_hex_literal_compares_bytes, assert_query_fails,
    assert_text_columns, assert_type_matrix, column_adapter_notes, column_comment,
    column_nullability, create_proxied_schema_and_scripts, create_schema_and_scripts,
    create_virtual_schema_with_password, declared_types, enumerated_table_names, error_text,
    exa_conn, exa_conn_redacting, explain_virtual_sql, has_broadcast_join_block,
    has_two_scan_wrapper, identifier_note, install_slc, int_column, isolated_pushdown_statement,
    note_of, pairs, parse_int, parse_numeric, partition_positions, pushdown_statements,
    query_error, reads, refuses, table_comment, text_column, upload_so, value_to_string,
};
use common::exasol_ws::ExaConn;
use common::pruning_cases::{
    Format, PRUNING_PARQUET_TABLE, VS_UNITY, assert_cases_hold,
    assert_grouped_aggregates_match_oracle, assert_one_shaped_file_per_label,
    assert_single_group_aggregates_match_oracle, parse_footer, sorted_ids,
};
use common::pruning_fixture::{
    PRUNING_FILES, PRUNING_PARTITION_COLUMN, PRUNING_TABLE, PRUNING_TYPED_PARTITION_COLUMN, d_text,
    day, hive_object_uri, instant, labels_named, names_data_file, oracle_statements,
    pruning_data_file, pruning_relative_path, write_pruning_hive_copy,
};
use common::raw_parquet::{
    delete_fixture_prefix, encode_parquet, get_fixture_object, put_fixture_object,
    write_parquet_fixture,
};
use common::script_output::{ScriptOutput, create_debug_adapter_schema};
use common::seed::{
    ALL_TYPES_IDS_TEXT, BINARY_MAP_VALUES_TEXT, BINARY_VALUES_TEXT, BOOLEAN_VALUES_TEXT,
    DATE_VALUES_TEXT, DECIMAL_10_2_VALUES_TEXT, DECIMAL_18_0_VALUES_TEXT, DECIMAL_36_6_VALUES_TEXT,
    DECIMAL_38_10_VALUES_TEXT, FLOAT32_VALUES_TEXT, INT_LIST_VALUES_TEXT, INT8_VALUES_TEXT,
    INT16_VALUES_TEXT, INT32_VALUES_TEXT, STRUCT_BINARY_VALUES_TEXT, TEXT_VALUES_TEXT,
    TIMESTAMP_VALUES_TEXT, all_types_ids, binary_keyed_map_values, binary_values, boolean_values,
    date_values, decimal_10_2_values, decimal_18_0_values, decimal_36_6_values,
    decimal_38_10_values, float32_values, int_list_values, int_string_struct_values, int8_values,
    int16_values, int32_values, string_int_map_values, struct_binary_values, text_values,
    timestamp_values,
};
use common::stack::{
    self, ASSUME_ROLE_ARN, ASSUME_ROLE_BASE_ACCESS_KEY, ASSUME_ROLE_BASE_SECRET_KEY,
    ASSUME_ROLE_EXTERNAL_ID, CatalogConnectionPassword, build_create_connection_sql,
    local_stack_connection_password, wait_for_exasol, wait_for_seaweedfs, wait_for_url,
};
use common::timestamp_precision::expected_timestamp_precision;

use arrow::array::{Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use serde_json::{Value as Json, json};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

const VS_NAME: &str = "UNITY_DELTA_E2E_VS";
const CONN_NAME: &str = "UNITY_CATALOG_CREDS";
const UNITY_NAMESPACE: &str = "unity.delta_e2e";
const UNITY_CATALOG_URI_INTERNAL: &str = "http://unitycatalog:8080";

const READINESS_TIMEOUT: Duration = Duration::from_secs(30);

const EXPECTED_TABLES: &[&str] = &[
    "TABLE_WITH_DV",
    "CM_NAME_MODE",
    "CM_ID_MODE",
    "BASIC_PARTITIONED",
    "MULTI_PART_STATS",
    "STATS_ALL_TYPES",
    "UNSHREDDED_VARIANT",
    "TYPE_WIDENING",
    "SALES_PARQUET",
    "ALL_TYPES_PARQUET",
    "DELTA_EXTRA_TYPES",
];

/// `multi-part-stats` commits these IDs in this order, one row and one data file each.
const MULTI_PART_STATS_IDS: [i64; 5] = [1, 2, 3, 4, 5];

/// Outside the Delta fixtures' `s3://warehouse/delta/` prefix, so they never collide.
const SALES_PARQUET_LOCATION: &str = "s3://warehouse/unity_parquet/sales_parquet";
const ALL_TYPES_PARQUET_LOCATION: &str = "s3://warehouse/unity_parquet/all_types_parquet";
const DELTA_EXTRA_TYPES_LOCATION: &str = "s3://warehouse/unity_delta/delta_extra_types";
const CM_NAME_MODE_PARTITIONED_LOCATION: &str =
    "s3://warehouse/unity_delta/cm_name_mode_partitioned";
const UNKNOWN_READER_FEATURE_LOCATION: &str = "s3://warehouse/unity_delta/unknown_reader_feature";

const PRUNING_DELTA_LOCATION: &str = "s3://warehouse/delta_pruning/pruning_cases";
const PRUNING_PARQUET_BASE: &str = "s3://warehouse/parquet_pruning/";
const TYPED_PARTITIONS_TABLE: &str = "typed_partitions";
const TYPED_PARTITIONS_LOCATION: &str = "s3://warehouse/parquet_pruning/typed_partitions";
/// Each file's label, `id` values, and Hive path. The partition columns are `pi` integer, `pdt`
/// date, `pts` timestamp, `pf` float, `pd` double, and `pb` boolean. `t4` logs its float and
/// double as `-0.0`, which compares equal to `0`.
const TYPED_PARTITION_FILES: [(&str, &[i64], &str); 4] = [
    (
        "t1",
        &[1, 2],
        "pi=9/pdt=2024-03-01/pts=2024-03-01 00:00:00/pf=0.5/pd=0.1/pb=true",
    ),
    (
        "t2",
        &[3, 4, 5],
        "pi=10/pdt=2024-03-02/pts=2024-03-01 12:00:00/pf=1.5/pd=2.0/pb=false",
    ),
    (
        "t3",
        &[6],
        "pi=__HIVE_DEFAULT_PARTITION__/pdt=__HIVE_DEFAULT_PARTITION__/\
         pts=__HIVE_DEFAULT_PARTITION__/pf=__HIVE_DEFAULT_PARTITION__/\
         pd=__HIVE_DEFAULT_PARTITION__/pb=__HIVE_DEFAULT_PARTITION__",
    ),
    (
        "t4",
        &[7],
        "pi=11/pdt=2024-02-29/pts=2024-02-29 00:00:00/pf=-0.0/pd=-0.0/pb=true",
    ),
];
/// Its own schema, so `VS_NAME` never enumerates the pruning table.
const PRUNING_UNITY_NAMESPACE: &str = "unity.e2e_pruning";
const PRUNING_DELTA_CONN: &str = "PRUNING_DELTA_CREDS";

fn unity_port() -> u16 {
    std::env::var("LH_UNITY_PORT")
        .ok()
        .and_then(|s| s.trim().parse::<u16>().ok())
        .unwrap_or(18080)
}

/// A 2xx on `catalogs` proves the server is serving, not merely that the port is open.
fn wait_for_unity_catalog() {
    let url = format!(
        "http://localhost:{}/api/2.1/unity-catalog/catalogs",
        unity_port()
    );
    wait_for_url(&url, READINESS_TIMEOUT);
}

static SETUP_DONE: OnceLock<()> = OnceLock::new();

fn setup() {
    SETUP_DONE.get_or_init(|| {
        wait_for_exasol();
        wait_for_seaweedfs();
        wait_for_unity_catalog();

        install_slc();
        upload_so();
        let mut conn = exa_conn();
        create_schema_and_scripts(&mut conn);
        for statement in oracle_statements() {
            conn.execute(&statement);
        }

        seed_sales_parquet_table();
        seed_all_types_parquet_table();
        seed_delta_extra_types_table();
        seed_cm_name_mode_partitioned_table();
        seed_unknown_reader_feature_table();
        seed_pruning_delta_table();
        seed_typed_partitions_table();

        create_unity_virtual_schema(&mut conn);
        create_unity_role_virtual_schema(&mut conn);
        create_unity_vended_virtual_schema(&mut conn);
        create_catalog_copy_virtual_schema(&mut conn);
        create_virtual_schema_with_password(
            &mut conn,
            &VsProps::new(VS_UNITY, PRUNING_UNITY_NAMESPACE)
                .with_catalog_kind("UNITY_CATALOG")
                .with_catalog_conn_name(PRUNING_DELTA_CONN),
            UNITY_CATALOG_URI_INTERNAL,
            &local_stack_connection_password(),
        );
    });
}

fn create_unity_virtual_schema(conn: &mut ExaConn) {
    create_virtual_schema_with_password(
        conn,
        &VsProps::new(VS_NAME, UNITY_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(CONN_NAME)
            .without_parallelism_factor(),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );
}

/// Over the seeded entries whose catalog metadata deliberately disagrees with their Delta logs.
const COPY_VS_NAME: &str = "UNITY_CATALOG_COPY_VS";

/// Runs CREATE through `conn.execute`, so a CREATE that fails over the unusable entries fails
/// every test.
fn create_catalog_copy_virtual_schema(conn: &mut ExaConn) {
    create_virtual_schema_with_password(
        conn,
        &VsProps::new(COPY_VS_NAME, "unity.delta_catalog_copy")
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(CONN_NAME),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );
}

/// A second Virtual Schema over the SAME seeded `unity.delta_e2e` namespace.
const VS_ROLE_NAME: &str = "UNITY_DELTA_ROLE_VS";
/// Catalog CONNECTION carrying the assume-role identity instead of static keys.
const CONN_ROLE_NAME: &str = "UNITY_ROLE_CATALOG_CREDS";

/// A CONNECTION with no `use_vended_credentials` that instead names the
/// assume-role identity: the base key pair, the role,
/// its external id, and SeaweedFS's own STS as `aws_sts_endpoint`.
fn create_unity_role_virtual_schema(conn: &mut ExaConn) {
    let password = CatalogConnectionPassword {
        access_key: ASSUME_ROLE_BASE_ACCESS_KEY.to_string(),
        secret_key: ASSUME_ROLE_BASE_SECRET_KEY.to_string(),
        aws_assume_role_arn: Some(ASSUME_ROLE_ARN.to_string()),
        aws_external_id: Some(ASSUME_ROLE_EXTERNAL_ID.to_string()),
        aws_sts_endpoint: Some(stack::seaweedfs_url_internal()),
        ..local_stack_connection_password()
    };
    create_virtual_schema_with_password(
        conn,
        &VsProps::new(VS_ROLE_NAME, UNITY_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(CONN_ROLE_NAME)
            .without_parallelism_factor(),
        UNITY_CATALOG_URI_INTERNAL,
        &password,
    );
}

/// A third Virtual Schema over the SAME seeded `unity.delta_e2e` namespace, reading storage
/// with the session credentials Unity Catalog vends per table.
const VS_VENDED_NAME: &str = "UNITY_DELTA_VENDED_VS";
const CONN_VENDED_NAME: &str = "UNITY_VENDED_CATALOG_CREDS";

/// UC OSS vends no S3 endpoint, so the CONNECTION's endpoint and region still address SeaweedFS.
fn create_unity_vended_virtual_schema(conn: &mut ExaConn) {
    create_virtual_schema_with_password(
        conn,
        &VsProps::new(VS_VENDED_NAME, UNITY_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(CONN_VENDED_NAME),
        UNITY_CATALOG_URI_INTERNAL,
        &CatalogConnectionPassword {
            use_vended_credentials: true,
            ..local_stack_connection_password()
        },
    );
}

/// `year`/`region` are partition directories, not in-file columns.
fn seed_sales_parquet_table() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let files: [(&str, &[i64], &[f64]); 3] = [
        ("year=2024/region=eu/p1.parquet", &[1, 2], &[100.0, 200.0]),
        ("year=2024/region=us/p2.parquet", &[3], &[300.0]),
        ("year=2025/region=eu/p3.parquet", &[4], &[400.0]),
    ];
    for (file, ids, amounts) in files {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Float64Array::from(amounts.to_vec())),
            ],
        )
        .expect("sales_parquet batch");
        write_parquet_fixture(&format!("{SALES_PARQUET_LOCATION}/{file}"), batch);
    }

    register_unity_table(&UnityTable {
        namespace: UNITY_NAMESPACE,
        name: "sales_parquet",
        format: "PARQUET",
        location: SALES_PARQUET_LOCATION,
        columns: &[
            ("id", json!("long"), "LONG"),
            ("amount", json!("double"), "DOUBLE"),
            ("year", json!("integer"), "INT"),
            ("region", json!("string"), "STRING"),
        ],
        partitions: &["year", "region"],
        name_mapped: false,
    });
}

fn spark_field(name: &str, spark_type: &Json) -> Json {
    json!({"name": name, "type": spark_type, "nullable": true, "metadata": {}})
}

fn struct_type(members: &[(&str, &str)]) -> Json {
    let fields: Vec<Json> = members
        .iter()
        .map(|(name, member_type)| spark_field(name, &json!(member_type)))
        .collect();
    json!({"type": "struct", "fields": fields})
}

/// A Unity table fixture: `register_unity_table` registers it and `write_delta_table` writes its
/// Delta log from the same columns.
struct UnityTable<'a> {
    namespace: &'a str,
    name: &'a str,
    format: &'a str,
    location: &'a str,
    columns: &'a [(&'a str, Json, &'a str)],
    partitions: &'a [&'a str],
    /// Name-mode column mapping: column `c` is stored as `col-c`, in data files and in
    /// `add.partitionValues` alike (Delta PROTOCOL.md § Column Mapping).
    name_mapped: bool,
}

impl UnityTable<'_> {
    fn field(&self, position: usize, name: &str, spark_type: &Json) -> Json {
        let mut field = spark_field(name, spark_type);
        if self.name_mapped {
            field["metadata"] = json!({
                "delta.columnMapping.id": position + 1,
                "delta.columnMapping.physicalName": format!("col-{name}"),
            });
        }
        field
    }

    /// The Delta table properties, which Unity Catalog carries as the table's `properties`.
    fn configuration(&self) -> Json {
        if self.name_mapped {
            json!({
                "delta.columnMapping.mode": "name",
                "delta.columnMapping.maxColumnId": self.columns.len().to_string(),
            })
        } else {
            json!({})
        }
    }
}

fn split_unity_namespace(namespace: &str) -> (&str, &str) {
    namespace
        .split_once('.')
        .unwrap_or_else(|| panic!("Unity namespace {namespace} is not <catalog>.<schema>"))
}

/// A column's Spark type is the `type` of the `StructField` JSON the reader reads. Creates the
/// schema if absent and replaces any earlier registration, so no fixture meets a stale one.
fn register_unity_table(table: &UnityTable) {
    register_unity_table_with_properties(table, &[]);
}

/// [`register_unity_table`] with `extra` added to the table's `properties`.
fn register_unity_table_with_properties(table: &UnityTable, extra: &[(&str, &str)]) {
    let UnityTable {
        namespace,
        name,
        format,
        location,
        columns,
        partitions,
        ..
    } = table;
    let columns: Vec<Json> = columns
        .iter()
        .enumerate()
        .map(|(position, (column, spark_type, type_name))| {
            let type_text = spark_type
                .as_str()
                .or(spark_type["type"].as_str())
                .unwrap_or_default();
            let mut entry = json!({
                "name": column, "type_text": type_text, "type_name": type_name,
                "type_json": table.field(position, column, spark_type).to_string(),
                "position": position, "nullable": true
            });
            if let Some(index) = partitions.iter().position(|p| p == column) {
                entry["partition_index"] = index.into();
            }
            entry
        })
        .collect();

    let mut properties = table.configuration();
    for (key, value) in extra {
        properties[*key] = json!(value);
    }

    let (catalog_name, schema_name) = split_unity_namespace(namespace);
    replace_unity_table(
        namespace,
        name,
        json!({
            "name": name, "catalog_name": catalog_name, "schema_name": schema_name,
            "table_type": "EXTERNAL", "data_source_format": format,
            "storage_location": location, "columns": columns,
            "properties": properties
        }),
    );
}

/// Registers `body` as `namespace.name`, replacing an earlier registration.
fn replace_unity_table(namespace: &str, name: &str, body: Json) {
    let base = format!("{}/api/2.1/unity-catalog", unity_catalog_url());
    let client = reqwest::blocking::Client::new();
    ensure_unity_schema(&client, &base, namespace, None);

    let delete = client
        .delete(format!("{base}/tables/{namespace}.{name}"))
        .send()
        .unwrap_or_else(|e| panic!("DELETE {name}: {e}"));
    assert!(
        delete.status().is_success() || delete.status() == reqwest::StatusCode::NOT_FOUND,
        "DELETE {name} returned {}",
        delete.status()
    );

    let response = client
        .post(format!("{base}/tables"))
        .json(&body)
        .send()
        .unwrap_or_else(|e| panic!("POST {name}: {e}"));
    let status = response.status();
    assert!(
        status.is_success(),
        "POST {name} failed: {status}: {}",
        response.text().unwrap_or_default()
    );
}

/// The rule of `ensure` in `scripts/unity/seed.sh`: Unity Catalog OSS answers a re-create with
/// HTTP 400 and an `*_ALREADY_EXISTS` error code, which leaves the wanted end state.
fn ensure_unity_schema(
    client: &reqwest::blocking::Client,
    base: &str,
    namespace: &str,
    storage_root: Option<&str>,
) {
    let (catalog_name, schema_name) = split_unity_namespace(namespace);
    let response = client
        .post(format!("{base}/schemas"))
        .json(&json!({
            "name": schema_name, "catalog_name": catalog_name, "storage_root": storage_root
        }))
        .send()
        .unwrap_or_else(|e| panic!("POST schema {catalog_name}.{schema_name}: {e}"));
    let status = response.status();
    let body = response.text().unwrap_or_else(|e| {
        panic!("read the POST schema {catalog_name}.{schema_name} response body: {e}")
    });
    let already_exists = serde_json::from_str::<Json>(&body).is_ok_and(|error| {
        error["error_code"]
            .as_str()
            .is_some_and(|code| code.ends_with("_ALREADY_EXISTS"))
    });
    assert!(
        status == reqwest::StatusCode::OK || already_exists,
        "POST schema {catalog_name}.{schema_name} failed: {status}: {body}"
    );
}

/// Every Spark type a Unity Parquet table can declare, except the `long` and `double` that
/// `sales_parquet` carries; `c_variant` has no data, because the reader refuses it at plan time.
fn seed_all_types_parquet_table() {
    let columns = [
        ("id", Some(all_types_ids()), json!("long"), "LONG"),
        ("c_byte", Some(int8_values()), json!("byte"), "BYTE"),
        ("c_short", Some(int16_values()), json!("short"), "SHORT"),
        ("c_int", Some(int32_values()), json!("integer"), "INT"),
        ("c_float", Some(float32_values()), json!("float"), "FLOAT"),
        (
            "c_boolean",
            Some(boolean_values()),
            json!("boolean"),
            "BOOLEAN",
        ),
        ("c_string", Some(text_values()), json!("string"), "STRING"),
        (
            "c_decimal_10_2",
            Some(decimal_10_2_values()),
            json!("decimal(10,2)"),
            "DECIMAL",
        ),
        (
            "c_decimal_18_0",
            Some(decimal_18_0_values()),
            json!("decimal(18,0)"),
            "DECIMAL",
        ),
        (
            "c_decimal_36_6",
            Some(decimal_36_6_values()),
            json!("decimal(36,6)"),
            "DECIMAL",
        ),
        (
            "c_decimal_38_10",
            Some(decimal_38_10_values()),
            json!("decimal(38,10)"),
            "DECIMAL",
        ),
        ("c_date", Some(date_values()), json!("date"), "DATE"),
        (
            "c_timestamp",
            Some(timestamp_values(Some("UTC"))),
            json!("timestamp"),
            "TIMESTAMP",
        ),
        (
            "c_timestamp_ntz",
            Some(timestamp_values(None)),
            json!("timestamp_ntz"),
            "TIMESTAMP_NTZ",
        ),
        (
            "c_binary",
            Some(binary_values(&DataType::Binary)),
            json!("binary"),
            "BINARY",
        ),
        (
            "c_array",
            Some(int_list_values()),
            json!({"type": "array", "elementType": "integer", "containsNull": true}),
            "ARRAY",
        ),
        (
            "c_map",
            Some(string_int_map_values(
                vec!["k1", "k2"],
                vec![1, 2],
                [2, 0, 0],
            )),
            json!({
                "type": "map", "keyType": "string", "valueType": "integer",
                "valueContainsNull": true
            }),
            "MAP",
        ),
        (
            "c_struct",
            Some(int_string_struct_values("a", "b", "x")),
            struct_type(&[("a", "integer"), ("b", "string")]),
            "STRUCT",
        ),
        (
            "c_struct_binary",
            Some(struct_binary_values(None)),
            struct_type(&[("x", "binary")]),
            "STRUCT",
        ),
        ("c_variant", None, json!("variant"), "VARIANT"),
    ];
    let batch =
        RecordBatch::try_from_iter_with_nullable(columns.iter().filter_map(
            |(name, data, _, _)| data.clone().map(|data| (*name, data, *name != "id")),
        ))
        .expect("all_types_parquet batch");
    write_parquet_fixture(
        &format!("{ALL_TYPES_PARQUET_LOCATION}/part-00000.parquet"),
        batch,
    );

    let registered: Vec<_> = columns
        .into_iter()
        .map(|(name, _, spark_type, type_name)| (name, spark_type, type_name))
        .collect();
    register_unity_table(&UnityTable {
        namespace: UNITY_NAMESPACE,
        name: "all_types_parquet",
        format: "PARQUET",
        location: ALL_TYPES_PARQUET_LOCATION,
        columns: &registered,
        partitions: &[],
        name_mapped: false,
    });
}

/// The Delta types `stats_all_types` lacks: the decimal matrix, a binary column without column
/// mapping, a binary struct member, and a binary map key, in one data file with no reader feature.
fn seed_delta_extra_types_table() {
    let batch = RecordBatch::try_from_iter_with_nullable(vec![
        ("id", all_types_ids(), false),
        ("c_decimal_10_2", decimal_10_2_values(), true),
        ("c_decimal_18_0", decimal_18_0_values(), true),
        ("c_decimal_36_6", decimal_36_6_values(), true),
        ("c_decimal_38_10", decimal_38_10_values(), true),
        ("c_binary", binary_values(&DataType::Binary), true),
        ("c_struct_binary", struct_binary_values(None), true),
        (
            "c_map_binary",
            binary_keyed_map_values(binary_values, None),
            true,
        ),
    ])
    .expect("delta_extra_types batch");

    let columns = [
        ("id", json!("long"), "LONG"),
        ("c_decimal_10_2", json!("decimal(10,2)"), "DECIMAL"),
        ("c_decimal_18_0", json!("decimal(18,0)"), "DECIMAL"),
        ("c_decimal_36_6", json!("decimal(36,6)"), "DECIMAL"),
        ("c_decimal_38_10", json!("decimal(38,10)"), "DECIMAL"),
        ("c_binary", json!("binary"), "BINARY"),
        ("c_struct_binary", struct_type(&[("x", "binary")]), "STRUCT"),
        (
            "c_map_binary",
            json!({
                "type": "map", "keyType": "binary", "valueType": "integer",
                "valueContainsNull": true
            }),
            "MAP",
        ),
    ];
    let table = UnityTable {
        namespace: UNITY_NAMESPACE,
        name: "delta_extra_types",
        format: "DELTA",
        location: DELTA_EXTRA_TYPES_LOCATION,
        columns: &columns,
        partitions: &[],
        name_mapped: false,
    };
    write_delta_table(
        &table,
        &[DeltaDataFile {
            path: "part-00000.parquet".to_string(),
            partition_values: json!({}),
            parquet: encode_parquet(&batch),
            stats: json!({"numRecords": 3}),
        }],
    );
    register_unity_table(&table);
}

/// No vendored fixture is both column-mapped and partitioned. Each data file holds only
/// `col-id`, and its `letter` lives in the log under `col-letter`.
fn seed_cm_name_mode_partitioned_table() {
    let columns = [
        ("id", json!("long"), "LONG"),
        ("letter", json!("string"), "STRING"),
    ];
    let table = UnityTable {
        namespace: UNITY_NAMESPACE,
        name: "cm_name_mode_partitioned",
        format: "DELTA",
        location: CM_NAME_MODE_PARTITIONED_LOCATION,
        columns: &columns,
        partitions: &["letter"],
        name_mapped: true,
    };
    let files: Vec<DeltaDataFile> = [(1, "a"), (2, "b")]
        .into_iter()
        .map(|(id, letter)| DeltaDataFile {
            path: format!("col-letter={letter}/part-0.parquet"),
            partition_values: json!({ "col-letter": letter }),
            parquet: encode_parquet(
                &RecordBatch::try_from_iter(vec![(
                    "col-id",
                    Arc::new(Int64Array::from(vec![id])) as _,
                )])
                .expect("cm_name_mode_partitioned batch"),
            ),
            stats: json!({"numRecords": 1}),
        })
        .collect();
    write_delta_table(&table, &files);
    register_unity_table(&table);
}

/// A reader feature no Delta reader implements, so no kernel upgrade makes this table readable.
fn seed_unknown_reader_feature_table() {
    let columns = [("id", json!("long"), "LONG")];
    let table = UnityTable {
        namespace: UNITY_NAMESPACE,
        name: "unknown_reader_feature",
        format: "DELTA",
        location: UNKNOWN_READER_FEATURE_LOCATION,
        columns: &columns,
        partitions: &[],
        name_mapped: false,
    };
    let batch = RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(vec![1])) as _)])
        .expect("unknown_reader_feature batch");
    write_delta_table_with_protocol(
        &table,
        &json!({
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["someFutureFeature"], "writerFeatures": ["someFutureFeature"]
        }),
        &[DeltaDataFile {
            path: "part-00000.parquet".to_string(),
            partition_values: json!({}),
            parquet: encode_parquet(&batch),
            stats: json!({"numRecords": 1}),
        }],
    );
    register_unity_table(&table);
}

/// One data file of a `write_delta_table` commit, at `path` relative to the table root.
struct DeltaDataFile {
    path: String,
    partition_values: Json,
    parquet: Bytes,
    stats: Json,
}

/// Drops `location` and writes one commit anew, so no run overwrites a live log entry or data file
/// (Delta PROTOCOL.md § Creation of New Log Entries).
fn write_delta_table(table: &UnityTable, files: &[DeltaDataFile]) {
    write_delta_table_with_protocol(table, &delta_protocol(table), files);
}

fn write_delta_table_with_protocol(table: &UnityTable, protocol: &Json, files: &[DeltaDataFile]) {
    let UnityTable {
        location,
        columns,
        partitions: partition_columns,
        ..
    } = table;
    delete_fixture_prefix(location);
    let fields: Vec<Json> = columns
        .iter()
        .enumerate()
        .map(|(position, (name, spark_type, _))| table.field(position, name, spark_type))
        .collect();
    let id = location
        .rsplit('/')
        .next()
        .expect("a table location has a last path segment");
    let mut log = vec![
        json!({"protocol": protocol}),
        json!({"metaData": {
            "id": id, "format": {"provider": "parquet", "options": {}},
            "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
            "partitionColumns": partition_columns, "configuration": table.configuration(),
            "createdTime": 0
        }}),
    ];
    for file in files {
        put_fixture_object(&format!("{location}/{}", file.path), file.parquet.clone());
        log.push(json!({"add": {
            "path": file.path, "partitionValues": file.partition_values,
            "size": file.parquet.len(), "modificationTime": 0, "dataChange": true,
            "stats": file.stats.to_string()
        }}));
    }
    let log: Vec<String> = log.iter().map(Json::to_string).collect();
    put_fixture_object(&delta_first_commit_uri(location), log.join("\n").into());
}

fn delta_first_commit_uri(location: &str) -> String {
    format!("{location}/_delta_log/00000000000000000000.json")
}

/// Delta PROTOCOL.md § Timestamp without timezone: a `timestamp_ntz` column needs reader
/// version 3, writer version 7, and `timestampNtz` in both feature lists. § Column Mapping:
/// reader version 2 and writer version 5 enable it.
fn delta_protocol(table: &UnityTable) -> Json {
    if table.name_mapped {
        return json!({"minReaderVersion": 2, "minWriterVersion": 5});
    }
    if table
        .columns
        .iter()
        .any(|(_, spark_type, _)| spark_type == "timestamp_ntz")
    {
        json!({
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["timestampNtz"], "writerFeatures": ["timestampNtz"]
        })
    } else {
        json!({"minReaderVersion": 1, "minWriterVersion": 2})
    }
}

fn seed_pruning_delta_table() {
    let typed_partition = PRUNING_TYPED_PARTITION_COLUMN;
    let columns = [
        ("id", json!("long"), "LONG"),
        (PRUNING_PARTITION_COLUMN, json!("string"), "STRING"),
        ("k", json!("long"), "LONG"),
        ("s", json!("string"), "STRING"),
        ("x", json!("double"), "DOUBLE"),
        ("ts", json!("timestamp_ntz"), "TIMESTAMP_NTZ"),
        (typed_partition, json!("decimal(4,1)"), "DECIMAL"),
        ("d", json!("decimal(9,2)"), "DECIMAL"),
        ("f", json!("float"), "FLOAT"),
        ("dt", json!("date"), "DATE"),
        ("tz", json!("timestamp"), "TIMESTAMP"),
    ];
    let partitions = [PRUNING_PARTITION_COLUMN, typed_partition];
    let files: Vec<DeltaDataFile> = PRUNING_FILES
        .iter()
        .map(|file| {
            let parquet = pruning_data_file(file);
            DeltaDataFile {
                path: pruning_relative_path(file),
                partition_values: json!({
                    PRUNING_PARTITION_COLUMN: file.partition,
                    typed_partition: file.typed_partition,
                }),
                stats: pruning_stats(&parse_footer(parquet.clone(), file.label)),
                parquet,
            }
        })
        .collect();
    let table = UnityTable {
        namespace: PRUNING_UNITY_NAMESPACE,
        name: PRUNING_TABLE,
        format: "DELTA",
        location: PRUNING_DELTA_LOCATION,
        columns: &columns,
        partitions: &partitions,
        name_mapped: false,
    };
    write_delta_table(&table, &files);
    register_unity_table(&table);

    write_pruning_hive_copy(PRUNING_PARQUET_BASE);
    register_unity_table(&UnityTable {
        name: PRUNING_PARQUET_TABLE,
        format: "PARQUET",
        location: &format!("{PRUNING_PARQUET_BASE}{PRUNING_TABLE}"),
        ..table
    });
}

/// Drops the table root first, so no file of an earlier layout stays listed.
fn seed_typed_partitions_table() {
    delete_fixture_prefix(TYPED_PARTITIONS_LOCATION);
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    for (label, ids, path) in TYPED_PARTITION_FILES {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(ids.to_vec()))],
        )
        .expect("typed_partitions batch");
        write_parquet_fixture(
            &format!("{TYPED_PARTITIONS_LOCATION}/{path}/{label}.parquet"),
            batch,
        );
    }
    register_unity_table(&UnityTable {
        namespace: PRUNING_UNITY_NAMESPACE,
        name: TYPED_PARTITIONS_TABLE,
        format: "PARQUET",
        location: TYPED_PARTITIONS_LOCATION,
        columns: &[
            ("id", json!("long"), "LONG"),
            ("pi", json!("integer"), "INT"),
            ("pdt", json!("date"), "DATE"),
            ("pts", json!("timestamp"), "TIMESTAMP"),
            ("pf", json!("float"), "FLOAT"),
            ("pd", json!("double"), "DOUBLE"),
            ("pb", json!("boolean"), "BOOLEAN"),
        ],
        partitions: &["pi", "pdt", "pts", "pf", "pd", "pb"],
        name_mapped: false,
    });
}

/// The statistics a Delta writer derives from the data file's own footer.
fn pruning_stats(footer: &ParquetMetaData) -> Json {
    let mut stats = json!({
        "numRecords": footer.file_metadata().num_rows(),
        "nullCount": {},
        "minValues": {},
        "maxValues": {},
    });
    for column in PRUNING_STATS_COLUMNS {
        let (bounds, null_count) = footer_statistics(footer, column);
        stats["nullCount"][column] = json!(null_count);
        // Delta PROTOCOL.md § Per-file Statistics: a column NULL in every row carries no bound.
        if let Some((min, max)) = bounds {
            stats["minValues"][column] = delta_stat(column, min);
            stats["maxValues"][column] = delta_stat(column, max);
        }
    }
    stats
}

/// The pruning columns whose statistics the Delta log carries.
const PRUNING_STATS_COLUMNS: [&str; 7] = ["k", "s", "x", "d", "f", "dt", "tz"];

/// One footer statistic, before the Delta log spells it.
#[derive(Clone, Debug, PartialEq, PartialOrd)]
enum Stat {
    Int(i64),
    Float(f32),
    Double(f64),
    Text(String),
}

fn stat_bounds(values: impl IntoIterator<Item = Stat>) -> Option<(Stat, Stat)> {
    values.into_iter().fold(None, |bounds, value| {
        Some(match bounds {
            None => (value.clone(), value),
            Some((min, max)) => (
                if value < min { value.clone() } else { min },
                if value > max { value } else { max },
            ),
        })
    })
}

/// `column`'s statistic as the Delta log writes it: `d` is a scale-2 decimal, `dt` a date, and
/// `tz` a UTC timestamp at millisecond precision.
fn delta_stat(column: &str, stat: Stat) -> Json {
    match (column, stat) {
        ("d", Stat::Int(unscaled)) => serde_json::from_str(&d_text(unscaled.into()))
            .expect("a scale-2 decimal is a JSON number"),
        ("dt", Stat::Int(days)) => {
            let days = i32::try_from(days).expect("fixture days fit i32");
            json!(day(days).format("%Y-%m-%d").to_string())
        }
        ("tz", Stat::Int(micros)) => {
            json!(instant(micros).format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
        }
        (_, Stat::Int(value)) => json!(value),
        (_, Stat::Float(value)) => json!(value),
        (_, Stat::Double(value)) => json!(value),
        (_, Stat::Text(value)) => json!(value),
    }
}

fn assert_col_type(cols: &[(String, String)], column: &str, expected: &str) {
    let (_, actual) = cols
        .iter()
        .find(|(name, _)| name == column)
        .unwrap_or_else(|| panic!("column {column} not declared; got {cols:?}"));
    assert_eq!(actual, expected, "column {column}");
}

/// Scenario: A scoped refresh lists Unity table names without columns and loads only the requested tables
/// Scenario: Create virtual schema records each table's Unity Catalog identifier in its identifier note
/// Scenario: A Unity Catalog table's identity survives the round trip from the involved table
#[test]
fn unity_create_virtual_schema_lists_fixture_tables_and_columns() {
    setup();
    let mut conn = exa_conn();

    let tables = enumerated_table_names(&mut conn, VS_NAME);
    for expected in EXPECTED_TABLES {
        assert!(
            tables.iter().any(|t| t == expected),
            "createVirtualSchema must enumerate the seeded '{expected}' fixture table; got {tables:?}"
        );
        let identifier = identifier_note(&mut conn, VS_NAME, expected)
            .unwrap_or_else(|| panic!("{expected} must carry an identifier note"));
        assert!(
            identifier.eq_ignore_ascii_case(&format!("{UNITY_NAMESPACE}.{expected}")),
            "{expected}'s note must name its catalog.schema.table identifier, got {identifier}"
        );
    }

    let cm_cols = declared_types(&mut conn, VS_NAME, "CM_NAME_MODE");
    assert_col_type(&cm_cols, "ID", "DECIMAL(20,0)");
    assert_col_type(&cm_cols, "NAME", "VARCHAR(2000000)");
    assert_col_type(&cm_cols, "VALUE", "DOUBLE");

    let stats_cols = declared_types(&mut conn, VS_NAME, "STATS_ALL_TYPES");
    assert_col_type(&stats_cols, "ARRAY_COL", "VARCHAR(2000000)");

    let named = "CM_NAME_MODE";
    let others: Vec<&str> = EXPECTED_TABLES
        .iter()
        .copied()
        .filter(|table| *table != named)
        .collect();
    let named_notes = column_adapter_notes(&mut conn, VS_NAME, named);
    let other_declarations: Vec<_> = others
        .iter()
        .map(|table| declared_types(&mut conn, VS_NAME, table))
        .collect();
    let other_answers = count_statuses(&mut conn, &others);
    assert!(
        other_answers.iter().any(|(_, status)| status == "ok"),
        "the unrequested fixture tables must include a queryable one: {other_answers:?}"
    );
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS_NAME} REFRESH TABLES {named} NO_SUCH_TABLE"
    ));
    assert_eq!(
        column_adapter_notes(&mut conn, VS_NAME, named),
        named_notes,
        "REFRESH TABLES {named} re-declares {named} from the unchanged source"
    );
    let identifier = identifier_note(&mut conn, VS_NAME, named)
        .unwrap_or_else(|| panic!("{named} must keep its identifier note"));
    assert!(
        identifier.eq_ignore_ascii_case(&format!("{UNITY_NAMESPACE}.{named}")),
        "{named}'s note must still name its catalog.schema.table identifier, got {identifier}"
    );
    for (table, declaration) in others.iter().zip(other_declarations) {
        assert_eq!(
            declared_types(&mut conn, VS_NAME, table),
            declaration,
            "the unrequested {table} keeps its declaration"
        );
    }
    assert_eq!(
        count_statuses(&mut conn, &others),
        other_answers,
        "every unrequested table answers a query as it did before REFRESH TABLES"
    );
}

/// Each table's `SELECT COUNT(*)` outcome: a fixture table that is refused at scan stays refused.
fn count_statuses(conn: &mut ExaConn, tables: &[&str]) -> Vec<(String, String)> {
    tables
        .iter()
        .map(|table| {
            let response = conn.try_execute(&format!("SELECT COUNT(*) FROM {VS_NAME}.{table}"));
            (table.to_string(), value_to_string(&response["status"]))
        })
        .collect()
}

#[test]
fn unity_suite_fails_when_stack_unavailable() {
    let result = std::panic::catch_unwind(|| {
        wait_for_url(
            "http://127.0.0.1:1/api/2.1/unity-catalog/catalogs",
            Duration::from_secs(2),
        );
    });
    assert!(
        result.is_err(),
        "a readiness wait against an unreachable Unity Catalog stack must panic (fail), \
         never return Ok (skip)"
    );
}

#[test]
fn unity_credentials_never_appear_in_output() {
    const SENTINEL_TOKEN: &str = "UC_DUMMY_BEARER_TOKEN_SENTINEL";

    wait_for_exasol();
    let mut conn = exa_conn_redacting();

    let sentinel_password = CatalogConnectionPassword {
        token: Some(SENTINEL_TOKEN.to_string()),
        ..Default::default()
    };
    let base_sql = build_create_connection_sql(
        "UC_REDACTION_PROBE",
        UNITY_CATALOG_URI_INTERNAL,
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
        !panic_msg.contains(SENTINEL_TOKEN),
        "redacting execute() failure must not leak the bearer token: {panic_msg}"
    );
}

fn unity_catalog_url() -> String {
    format!("http://localhost:{}", unity_port())
}

/// Each table's rows as sorted text tuples, read through both the vended and the static virtual
/// schema; each read must reach the scan UDF and both must agree.
fn vended_and_static_rows_agree(conn: &mut ExaConn, table: &str) -> Vec<Vec<String>> {
    let mut rows_of = |vs: &str| {
        let sql = format!("SELECT * FROM {vs}.{table}");
        let pushed = explain_virtual_sql(conn, &sql);
        assert!(
            pushed.contains(SCAN_SCRIPT_NAME),
            "{vs}.{table} must drive the scan UDF: {pushed}"
        );
        let cols = conn.query_columns(&sql);
        let mut rows: Vec<Vec<String>> = (0..cols[0].len())
            .map(|row| cols.iter().map(|col| value_to_string(&col[row])).collect())
            .collect();
        rows.sort();
        rows
    };
    let vended = rows_of(VS_VENDED_NAME);
    let static_rows = rows_of(VS_NAME);
    assert!(!vended.is_empty(), "{table} must return rows");
    assert_eq!(
        vended, static_rows,
        "{table}: the vended-credential and static-credential schemas must return the same rows"
    );
    vended
}

/// Scenario: Vended and static credentials resolve the same scan
/// Scenario: Delta planning resolves its storage credential through the table's own catalog
#[test]
fn unity_delta_planning_agrees_under_vended_and_static_credentials() {
    setup();
    let mut conn = exa_conn();

    vended_and_static_rows_agree(&mut conn, "BASIC_PARTITIONED");
    let mut letters = text_column(
        &conn.query_columns(&format!(
            "SELECT LETTER FROM {VS_VENDED_NAME}.BASIC_PARTITIONED"
        ))[0],
    );
    letters.sort();
    assert_eq!(
        letters,
        [None, Some("a"), Some("a"), Some("b"), Some("c"), Some("e")]
            .map(|letter| letter.map(str::to_string)),
        "the vended path must return every logged partition value, the Hive default-partition \
         file's as NULL and never as the directory literal __HIVE_DEFAULT_PARTITION__"
    );

    let dv_rows = vended_and_static_rows_agree(&mut conn, "TABLE_WITH_DV");
    assert_eq!(
        dv_rows.len(),
        8,
        "the deletion vector removes 2 of table_with_dv's 10 physical rows on the vended path \
         too: {dv_rows:?}"
    );
    let values = conn.query_columns(&format!(
        "SELECT \"VALUE\" FROM {VS_VENDED_NAME}.TABLE_WITH_DV"
    ));
    let values: Vec<i64> = values[0].iter().map(parse_int).collect();
    assert!(
        !values.contains(&0) && !values.contains(&9),
        "the deleted values 0 and 9 must be absent: {values:?}"
    );
}

/// The distinct data-file paths the pushed SQL of `select_sql` hands the scan UDF, across every
/// shard fragment and every echoed copy; a Delta deletion vector is a `.bin`, never counted.
fn pushed_data_files(conn: &mut ExaConn, select_sql: &str) -> Vec<String> {
    let pushed = explain_virtual_sql(conn, select_sql);
    assert!(
        pushed.contains(SCAN_SCRIPT_NAME),
        "{select_sql} must drive the scan UDF, not an unaccelerated fallback: {pushed}"
    );
    let mut files: Vec<String> = pushed
        .match_indices(".parquet")
        .map(|(dot, extension)| {
            let end = dot + extension.len();
            let start = pushed[..end].rfind('"').map_or(0, |quote| quote + 1);
            pushed[start..end].to_string()
        })
        .collect();
    files.sort_unstable();
    files.dedup();
    files
}

fn table_ref(table: &str) -> String {
    format!("{VS_NAME}.{table}")
}

/// Returns the JSON value opening at `start` and the index past its closing bracket; brackets
/// inside quoted strings are skipped.
fn json_value_at(text: &str, start: usize) -> (serde_json::Value, usize) {
    let bytes = text.as_bytes();
    let (open, close) = match bytes[start] {
        b'{' => (b'{', b'}'),
        b'[' => (b'[', b']'),
        other => {
            panic!("expected a JSON object or array at offset {start}, found byte {other}: {text}")
        }
    };
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut end = None;
    for (i, &b) in bytes[start..].iter().enumerate() {
        if in_string {
            match b {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b if b == open => depth += 1,
            b if b == close => {
                depth -= 1;
                if depth == 0 {
                    end = Some(start + i + 1);
                    break;
                }
            }
            _ => {}
        }
    }
    let end = end.unwrap_or_else(|| panic!("unbalanced JSON at offset {start}: {text}"));
    let value = serde_json::from_str(&text[start..end])
        .unwrap_or_else(|e| panic!("expected valid JSON at offset {start} ({e}): {text}"));
    (value, end)
}

/// Scenario: A Delta data file carrying no deletion vector scans unchanged
/// Scenario: A Delta table returns the rows of its current version
#[test]
fn unity_delta_delete_free_table_returns_its_rows() {
    setup();
    let mut conn = exa_conn();

    let count = conn.query_scalar_i64(&format!(
        "SELECT COUNT(*) FROM {}",
        table_ref("MULTI_PART_STATS")
    ));
    assert_eq!(
        count, 5,
        "multi_part_stats' five active data files hold five rows in total"
    );

    let cols = conn.query_columns(&format!(
        "SELECT ID, \"VALUE\" FROM {}",
        table_ref("MULTI_PART_STATS")
    ));
    assert_eq!(cols.len(), 2, "expected ID, VALUE columns: {cols:?}");
    assert_eq!(
        cols[0].len(),
        5,
        "SELECT must return the same 5 rows COUNT(*) reports: {cols:?}"
    );
    assert!(
        cols.iter().all(|col| col.iter().all(|v| !v.is_null())),
        "a delete-free table's rows must carry real column values, not NULL: {cols:?}"
    );
}

/// Scenario: Session credentials are the storage credential when the CONNECTION does not vend
#[test]
fn unity_role_connection_reads_a_delta_table_through_the_session() {
    setup();
    let mut conn = exa_conn();

    let role_table = format!("{VS_ROLE_NAME}.MULTI_PART_STATS");
    let count = conn.query_scalar_i64(&format!("SELECT COUNT(*) FROM {role_table}"));
    assert_eq!(
        count, 5,
        "multi_part_stats' five active data files hold five rows in total"
    );

    let cols = conn.query_columns(&format!("SELECT ID, \"VALUE\" FROM {role_table}"));
    assert_eq!(cols.len(), 2, "expected ID, VALUE columns: {cols:?}");
    assert_eq!(
        cols[0].len(),
        5,
        "SELECT must return the same 5 rows COUNT(*) reports: {cols:?}"
    );
    assert!(
        cols.iter().all(|col| col.iter().all(|v| !v.is_null())),
        "a delete-free table's rows must carry real column values, not NULL: {cols:?}"
    );
}

/// Scenario: Deletion vectors compose with projection, filter, LIMIT, and aggregation
/// Scenario: A Delta table returns the rows of its current version
#[test]
fn unity_delta_deletion_vector_table_returns_only_live_rows() {
    setup();
    let mut conn = exa_conn();

    let count = conn.query_scalar_i64(&format!(
        "SELECT COUNT(*) FROM {}",
        table_ref("TABLE_WITH_DV")
    ));
    assert_eq!(
        count, 8,
        "the deletion vector removes 2 of table_with_dv's 10 physical rows"
    );

    let cols = conn.query_columns(&format!(
        "SELECT \"VALUE\" FROM {}",
        table_ref("TABLE_WITH_DV")
    ));
    let values: Vec<i64> = cols[0].iter().map(parse_int).collect();
    assert_eq!(values.len(), 8, "expected 8 live values: {values:?}");
    assert!(
        !values.contains(&0) && !values.contains(&9),
        "the deleted values 0 and 9 must be absent: {values:?}"
    );

    let filtered = conn.query_scalar_i64(&format!(
        "SELECT COUNT(*) FROM {} WHERE \"VALUE\" = 0",
        table_ref("TABLE_WITH_DV")
    ));
    assert_eq!(
        filtered, 0,
        "a predicate selecting a deleted row must return no row: the deletion \
         vector is applied beneath the pushed-down filter"
    );
}

/// Scenario: Each logical field carries the binding key its column-mapping mode selects
/// Scenario: A legacy-protocol table carries no explicit reader-feature list
/// Scenario: A Delta table returns the rows of its current version
#[test]
fn unity_delta_column_mapped_tables_return_logical_column_values() {
    setup();
    let mut conn = exa_conn();

    let id_mode = conn.query_columns(&format!(
        "SELECT ID, NAME, \"VALUE\" FROM {} ORDER BY ID",
        table_ref("CM_ID_MODE")
    ));
    let name_mode = conn.query_columns(&format!(
        "SELECT ID, NAME, \"VALUE\" FROM {} ORDER BY ID",
        table_ref("CM_NAME_MODE")
    ));

    let rows = |columns: &[Vec<Json>]| -> Vec<(i64, Option<String>, f64)> {
        let values = columns[2].iter().map(parse_numeric);
        let names = text_column(&columns[1]);
        int_column(&columns[0])
            .into_iter()
            .zip(names)
            .zip(values)
            .map(|((id, name), value)| (id, name, value))
            .collect()
    };
    let row = |id: i64, name: &str, value: f64| (id, Some(name.to_string()), value);

    // Each log updates one row and deletes another, and the files those commits remove stay in
    // the bucket: (2, Frank, 250) and (3, Grace, 350) here, (2, Bob, 200) and (1, Alice, 100) below.
    assert_eq!(
        rows(&id_mode),
        [
            row(1, "Emma", 150.0),
            row(2, "Frank", 275.0),
            row(4, "Henry", 450.0)
        ],
        "cm_id_mode reads its current version through its field ids"
    );
    assert_eq!(
        rows(&name_mode),
        [
            row(2, "Bob", 250.0),
            row(3, "Charlie", 300.0),
            row(4, "David", 400.0)
        ],
        "cm_name_mode reads its current version through its `col-<uuid>` physical names"
    );

    let partitioned = table_ref("CM_NAME_MODE_PARTITIONED");
    let letters = conn.query_columns(&format!("SELECT LETTER FROM {partitioned} ORDER BY ID"));
    assert_eq!(
        letters[0],
        [json!("a"), json!("b")],
        "partition values are logged under the physical name `col-letter` and read as LETTER"
    );
    assert_eq!(
        conn.query_scalar_i64(&format!("SELECT ID FROM {partitioned} WHERE LETTER = 'b'")),
        2,
        "a filter on the partition column matches by its physical name"
    );
}

/// Scenario: A partition column absent from the data file is materialized per file
/// Scenario: A materialized partition column is a first-class scan column
/// Scenario: A partition column returns each row's logged value, including NULL
#[test]
fn unity_delta_partitioned_table_returns_partition_values() {
    setup();
    let mut conn = exa_conn();

    let letters: Vec<Option<String>> = conn.query_columns(&format!(
        "SELECT LETTER FROM {}",
        table_ref("BASIC_PARTITIONED")
    ))[0]
        .iter()
        .map(|v| v.as_str().map(str::to_string))
        .collect();
    assert_eq!(
        letters.len(),
        6,
        "basic_partitioned's six files hold six rows: {letters:?}"
    );
    assert!(
        !letters
            .iter()
            .any(|l| l.as_deref() == Some("__HIVE_DEFAULT_PARTITION__")),
        "the Hive default-partition DIRECTORY literal must never surface as a \
         value: {letters:?}"
    );
    assert_eq!(
        letters.iter().filter(|l| l.is_none()).count(),
        1,
        "exactly one row's logged letter is NULL (the default-partition file): \
         {letters:?}"
    );

    let filtered = conn.query_scalar_i64(&format!(
        "SELECT COUNT(*) FROM {} WHERE LETTER = 'a'",
        table_ref("BASIC_PARTITIONED")
    ));
    assert_eq!(
        filtered, 2,
        "exactly the rows whose logged partition value is 'a' must match the filter"
    );

    let grouped = conn.query_columns(&format!(
        "SELECT LETTER, COUNT(*) FROM {} GROUP BY LETTER",
        table_ref("BASIC_PARTITIONED")
    ));
    assert_eq!(
        grouped.len(),
        2,
        "expected LETTER, COUNT(*) columns: {grouped:?}"
    );
    let mut group_counts: std::collections::HashMap<Option<String>, i64> = grouped[0]
        .iter()
        .zip(grouped[1].iter())
        .map(|(letter, count)| (letter.as_str().map(str::to_string), parse_int(count)))
        .collect();
    assert_eq!(
        group_counts.remove(&None),
        Some(1),
        "the NULL-letter group must hold exactly 1 row: {group_counts:?}"
    );
    assert_eq!(
        group_counts.remove(&Some("a".to_string())),
        Some(2),
        "group 'a' must hold exactly 2 rows: {group_counts:?}"
    );
    for letter in ["b", "c", "e"] {
        assert_eq!(
            group_counts.remove(&Some(letter.to_string())),
            Some(1),
            "group '{letter}' must hold exactly 1 row: {group_counts:?}"
        );
    }
    assert!(
        group_counts.is_empty(),
        "no group beyond NULL,a,b,c,e is expected: {group_counts:?}"
    );
}

/// Scenario: Every pushdown request shape plans each table from its file list and its column notes
/// Scenario: A Unity Catalog or Glue table is planned by the format its catalog reports
#[test]
fn unity_delta_join_and_aggregate_pushdown_return_correct_rows() {
    setup();
    let mut conn = exa_conn();

    let grouped = conn.query_columns(&format!(
        "SELECT ID, COUNT(*) FROM {} GROUP BY ID ORDER BY ID",
        table_ref("MULTI_PART_STATS")
    ));
    let groups: Vec<(i64, i64)> = grouped[0]
        .iter()
        .zip(grouped[1].iter())
        .map(|(id, count)| (parse_int(id), parse_int(count)))
        .collect();
    assert_eq!(
        groups,
        MULTI_PART_STATS_IDS.map(|id| (id, 1)),
        "GROUP BY ID over multi_part_stats' five one-row files"
    );

    let top3: Vec<i64> = conn.query_columns(&format!(
        "SELECT ID FROM {} ORDER BY ID DESC LIMIT 3",
        table_ref("MULTI_PART_STATS")
    ))[0]
        .iter()
        .map(parse_int)
        .collect();
    assert_eq!(top3, [5, 4, 3], "ORDER BY ID DESC LIMIT 3");

    // Broadcast goes to the smaller side by active-file bytes; cm_id_mode (5253) outweighs
    // basic_partitioned (4505), keeping the partitioned table on the broadcast side.
    let join_sql = format!(
        "SELECT p.LETTER, c.ID FROM {} p JOIN {} c ON p.NUMBER = c.ID",
        table_ref("BASIC_PARTITIONED"),
        table_ref("CM_ID_MODE")
    );
    let pushed = explain_virtual_sql(&mut conn, &join_sql);
    assert!(
        has_broadcast_join_block(&pushed),
        "the join must drive one broadcast scan UDF, not the two-scan fallback: {pushed}"
    );
    assert!(
        !has_two_scan_wrapper(&pushed),
        "the join must not fall back to the two-scan Exasol-joined shape: {pushed}"
    );
    let common_table_root_idx = pushed
        .find("\"table_root\":\"")
        .unwrap_or_else(|| panic!("expected the surrounding common spec's table_root: {pushed}"));
    let common_table_root_start = common_table_root_idx + "\"table_root\":\"".len();
    let common_table_root_end = pushed[common_table_root_start..]
        .find('"')
        .map(|rel| common_table_root_start + rel)
        .unwrap_or_else(|| panic!("unterminated table_root string: {pushed}"));
    let common_table_root = &pushed[common_table_root_start..common_table_root_end];
    assert!(
        common_table_root.contains("cdf-column-mapping-id-mode"),
        "the sharded (fact) side must be cm_id_mode, the larger of the two: {pushed}"
    );

    let join_key_idx = pushed
        .find("\"join\":{")
        .unwrap_or_else(|| panic!("expected a join block in the pushed SQL: {pushed}"));
    let join_value_start = join_key_idx + "\"join\":".len();
    let (join_value, _) = json_value_at(&pushed, join_value_start);
    let join_table_root = join_value["table_root"]
        .as_str()
        .unwrap_or_else(|| panic!("join block must carry a table_root: {join_value}"));
    assert!(
        join_table_root.contains("basic_partitioned"),
        "the broadcast (dimension) side's join block must carry \
         basic_partitioned's table root, the PARTITIONED table: {pushed}"
    );

    let join_cols = conn.query_columns(&join_sql);
    let mut actual_join: Vec<(Option<String>, i64)> = join_cols[0]
        .iter()
        .zip(join_cols[1].iter())
        .map(|(letter, id)| (letter.as_str().map(str::to_string), parse_int(id)))
        .collect();
    actual_join.sort_by_key(|a| a.1);

    // basic_partitioned holds (a,1) (b,2) (c,3) (a,4) (e,5) (NULL,6), and cm_id_mode the IDs 1,
    // 2, and 4, each in its own file of the vendored Delta logs.
    assert_eq!(
        actual_join,
        [
            (Some("a".into()), 1),
            (Some("b".into()), 2),
            (Some("a".into()), 4)
        ],
        "the broadcast join carries basic_partitioned's LETTER for each matching cm_id_mode ID"
    );
}

/// `byte_decimal` and `short_decimal` are refused per column (decision [15]).
const TYPE_WIDENING_SUPPORTED_COLUMNS: &str = "BYTE_LONG, INT_LONG, FLOAT_DOUBLE, BYTE_DOUBLE, SHORT_DOUBLE, INT_DOUBLE, \
     DECIMAL_DECIMAL_SAME_SCALE, DECIMAL_DECIMAL_GREATER_SCALE, INT_DECIMAL, LONG_DECIMAL, \
     DATE_TIMESTAMP_NTZ";

/// Scenario: Every allow-listed reader feature keeps its table queryable
/// Scenario: A refused column refuses only the requests that read or emit it
#[test]
fn unity_delta_variant_table_reads_its_other_columns() {
    setup();
    let mut conn = exa_conn();
    let table = table_ref("UNSHREDDED_VARIANT");

    // The log adds ids 0 to 99, then 0 and 1 again, and removes no file.
    let columns = conn.query_columns(&format!(
        "SELECT COUNT(*), COUNT(DISTINCT ID), SUM(ID) FROM {table}"
    ));
    let row: Vec<i64> = columns.iter().map(|column| parse_int(&column[0])).collect();
    assert_eq!(
        row,
        [102, 100, 4951],
        "the variantType-preview table must read its non-variant ID column"
    );

    let sql = format!("SELECT * FROM {table}");
    let msg = error_text(&conn.try_execute(&sql), &sql);
    assert!(
        msg.contains("variant") && msg.contains("'v'"),
        "SELECT * must be refused naming the variant column V: {msg}"
    );
    assert_eq!(conn.query_scalar_i64("SELECT 1 FROM DUAL"), 1);
}

/// Scenario: A refused table fails the query with a SQL error and leaves the session usable
/// Scenario: A pushdown request under the Unity Catalog kind is planned as a Delta scan
/// Scenario: A reader feature outside the allow-list fails the query
#[test]
fn unity_delta_unsupported_reader_feature_fails_the_query_loud() {
    setup();
    let mut conn = exa_conn();

    let table = "UNKNOWN_READER_FEATURE";
    let feature = "someFutureFeature";
    let sql = format!("SELECT * FROM {} LIMIT 1", table_ref(table));
    let msg = error_text(&conn.try_execute(&sql), &sql);
    assert!(
        msg.contains(feature) && msg.contains("/unknown_reader_feature"),
        "{table}'s error must name its unsupported reader feature and its table root: {msg}"
    );
    assert!(
        !msg.to_lowercase().contains("lhadminsecret123"),
        "{table}'s error text must not contain a credential value: {msg}"
    );

    let survives = conn.query_scalar_i64("SELECT 1 FROM DUAL");
    assert_eq!(
        survives, 1,
        "the connection must survive the refusal: a crashed UDF VM would take \
         the session down, not return a clean SQL error"
    );
}

const CATALOG_MANAGED_NAMESPACE: &str = "unity.e2e_catalog_managed";
const CATALOG_MANAGED_VS: &str = "UNITY_CATALOG_MANAGED_VS";
const CATALOG_MANAGED_CONN: &str = "UNITY_CATALOG_MANAGED_CREDS";
const CATALOG_MANAGED_TABLE: &str = "orders";
/// Unity Catalog allocates a managed table's location only under a schema's storage root.
const CATALOG_MANAGED_STORAGE_ROOT: &str = "s3://warehouse/unity_catalog_managed";

fn catalog_managed_delta_api() -> String {
    let (catalog, schema) = split_unity_namespace(CATALOG_MANAGED_NAMESPACE);
    format!(
        "{}/api/2.1/unity-catalog/delta/v1/catalogs/{catalog}/schemas/{schema}",
        unity_catalog_url()
    )
}

/// The JSON answer of a Unity Catalog request that must succeed.
fn unity_answer(request: reqwest::blocking::RequestBuilder, what: &str) -> Json {
    let response = request.send().unwrap_or_else(|e| panic!("{what}: {e}"));
    let status = response.status();
    let body = response.text().unwrap_or_default();
    assert!(status.is_success(), "{what} failed: {status}: {body}");
    serde_json::from_str(&body).unwrap_or(Json::Null)
}

/// Removes `delta.feature.catalogManaged` from the entry of [`seed_catalog_managed_table`]'s
/// table, and guards the state the read needs: an entry without the key that Unity Catalog still
/// ratifies version 1 for.
fn remove_the_catalog_managed_key_from_the_entry() {
    let client = reqwest::blocking::Client::new();
    let entry_url = format!(
        "{}/api/2.1/unity-catalog/tables/{CATALOG_MANAGED_NAMESPACE}.{CATALOG_MANAGED_TABLE}",
        unity_catalog_url()
    );
    let table_url = format!(
        "{}/tables/{CATALOG_MANAGED_TABLE}",
        catalog_managed_delta_api()
    );
    let key = "delta.feature.catalogManaged";

    let entry = unity_answer(client.get(&entry_url), "load the entry");
    assert!(
        entry["properties"].get(key).is_some(),
        "Unity Catalog names a catalog-managed table by {key}: {entry}"
    );
    unity_answer(
        client.post(&table_url).json(&json!({
            "requirements": [{"type": "assert-table-uuid", "uuid": entry["table_id"]}],
            "updates": [{"action": "remove-properties", "removals": [key]}]
        })),
        "remove the feature key from the entry",
    );

    let entry = unity_answer(client.get(&entry_url), "load the entry");
    let loaded = unity_answer(client.get(&table_url), "load the catalog-managed table");
    assert_eq!(
        (
            entry["properties"].get(key),
            &loaded["latest-table-version"]
        ),
        (None, &json!(1)),
        "the fixture needs an entry without {key} and version 1 still ratified: {entry} {loaded}"
    );
}

/// A catalog-managed table as a Delta client creates one through Unity Catalog's Delta Tables
/// API: version 0 published in `_delta_log/`, version 1 ratified by the catalog but only staged
/// under `_delta_log/_staged_commits/`, and a published version 2 the catalog never ratified.
/// Each version adds one data file, holding the ids 1 and 2, 3, and 99 in turn. OSS Unity Catalog
/// 0.7.0 refuses an 11th unpublished commit with HTTP 429, so the table is recreated per run.
fn seed_catalog_managed_table() {
    let base = format!("{}/api/2.1/unity-catalog", unity_catalog_url());
    let client = reqwest::blocking::Client::new();
    ensure_unity_schema(
        &client,
        &base,
        CATALOG_MANAGED_NAMESPACE,
        Some(CATALOG_MANAGED_STORAGE_ROOT),
    );
    let delta_api = catalog_managed_delta_api();
    let delete = client
        .delete(format!(
            "{base}/tables/{CATALOG_MANAGED_NAMESPACE}.{CATALOG_MANAGED_TABLE}"
        ))
        .send()
        .unwrap_or_else(|e| panic!("DELETE {CATALOG_MANAGED_TABLE}: {e}"));
    assert!(
        delete.status().is_success() || delete.status() == reqwest::StatusCode::NOT_FOUND,
        "DELETE {CATALOG_MANAGED_TABLE} returned {}",
        delete.status()
    );

    let staging = unity_answer(
        client
            .post(format!("{delta_api}/staging-tables"))
            .json(&json!({"name": CATALOG_MANAGED_TABLE})),
        "create the staging table",
    );
    let location = staging["location"]
        .as_str()
        .expect("a staging table carries its location")
        .trim_end_matches('/')
        .to_string();
    let protocol = &staging["required-protocol"];
    let properties = &staging["required-properties"];
    let columns = json!({"type": "struct", "fields": [spark_field("id", &json!("long"))]});

    let data_file = |name: &str, ids: Vec<i64>| -> Json {
        let parquet = encode_parquet(
            &RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(ids)) as _)])
                .expect("catalog-managed batch"),
        );
        put_fixture_object(&format!("{location}/{name}"), parquet.clone());
        json!({"add": {
            "path": name, "partitionValues": {}, "size": parquet.len(),
            "modificationTime": 0, "dataChange": true
        }})
    };
    // Delta PROTOCOL.md § In-Commit Timestamps: commitInfo is the first action of every commit.
    let commit = |timestamp: i64, actions: Vec<Json>| -> Bytes {
        let mut lines = vec![json!({"commitInfo": {"inCommitTimestamp": timestamp}})];
        lines.extend(actions);
        let lines: Vec<String> = lines.iter().map(Json::to_string).collect();
        lines.join("\n").into()
    };

    let created_at = 1_700_000_000_000_i64;
    put_fixture_object(
        &delta_first_commit_uri(&location),
        commit(
            created_at,
            vec![
                json!({"protocol": {
                    "minReaderVersion": protocol["min-reader-version"],
                    "minWriterVersion": protocol["min-writer-version"],
                    "readerFeatures": protocol["reader-features"],
                    "writerFeatures": protocol["writer-features"],
                }}),
                json!({"metaData": {
                    "id": staging["table-id"], "format": {"provider": "parquet", "options": {}},
                    "schemaString": columns.to_string(), "partitionColumns": [],
                    "configuration": properties, "createdTime": created_at
                }}),
                data_file("part-0.parquet", vec![1, 2]),
            ],
        ),
    );
    unity_answer(
        client.post(format!("{delta_api}/tables")).json(&json!({
            "name": CATALOG_MANAGED_TABLE, "location": location, "table-type": "MANAGED",
            "columns": columns, "protocol": protocol, "properties": properties,
            "last-commit-timestamp-ms": created_at
        })),
        "create the catalog-managed table",
    );

    let ratified_at = created_at + 1_000;
    let staged_name = "00000000000000000001.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json";
    let staged = commit(ratified_at, vec![data_file("part-1.parquet", vec![3])]);
    put_fixture_object(
        &format!("{location}/_delta_log/_staged_commits/{staged_name}"),
        staged.clone(),
    );
    unity_answer(
        client
            .post(format!("{delta_api}/tables/{CATALOG_MANAGED_TABLE}"))
            .json(&json!({
                "requirements": [{"type": "assert-table-uuid", "uuid": staging["table-id"]}],
                "updates": [{"action": "add-commit", "commit": {
                    "version": 1, "timestamp": ratified_at, "file-name": staged_name,
                    "file-size": staged.len(), "file-modification-timestamp": ratified_at
                }}]
            })),
        "ratify version 1",
    );

    put_fixture_object(
        &format!("{location}/_delta_log/00000000000000000002.json"),
        commit(
            ratified_at + 1_000,
            vec![data_file("part-2.parquet", vec![99])],
        ),
    );

    let loaded = unity_answer(
        client.get(format!("{delta_api}/tables/{CATALOG_MANAGED_TABLE}")),
        "load the catalog-managed table",
    );
    let ratified: Vec<&Json> = loaded["commits"]
        .as_array()
        .expect("a catalog-managed table lists its commits")
        .iter()
        .map(|commit| &commit["version"])
        .collect();
    assert_eq!(
        (&loaded["latest-table-version"], ratified),
        (&json!(1), vec![&json!(1)]),
        "the fixture needs version 1 ratified and unpublished: {loaded}"
    );
}

/// Scenario: A catalog-managed Delta table reads at the version Unity Catalog ratified
/// Scenario: A catalog-managed Delta table Unity Catalog reports no ratified version for is refused
#[test]
fn unity_catalog_managed_delta_table_reads_at_the_ratified_version() {
    setup();
    seed_catalog_managed_table();
    let mut conn = exa_conn();
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(CATALOG_MANAGED_VS, CATALOG_MANAGED_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(CATALOG_MANAGED_CONN),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );

    let table = format!(
        "{CATALOG_MANAGED_VS}.{}",
        CATALOG_MANAGED_TABLE.to_uppercase()
    );
    assert_eq!(
        sorted_ids(&mut conn, &format!("SELECT ID FROM {table}")),
        vec![1, 2, 3],
        "the ratified version 1 adds id 3 from its staged commit, and the unratified \
         version 2 adds no row"
    );
    assert_eq!(
        conn.query_scalar_i64(&format!("SELECT SUM(ID) FROM {table} WHERE ID > 1")),
        5
    );

    remove_the_catalog_managed_key_from_the_entry();
    assert_eq!(
        sorted_ids(&mut conn, &format!("SELECT ID FROM {table}")),
        vec![1, 2, 3],
        "an entry without the feature key still reads at the ratified version, because the log \
         sends the adapter to the catalog"
    );

    conn.execute(&format!("DROP VIRTUAL SCHEMA {CATALOG_MANAGED_VS} CASCADE"));
}

const FLAGGED_PLAIN_TABLE: &str = "flagged_plain";
const UNFLAGGED_CATALOG_MANAGED_TABLE: &str = "unflagged_catalog_managed";

/// Two external entries whose `catalogManaged` property contradicts their log: a plain table
/// named catalog-managed, and a catalog-managed log named plain. Unity Catalog manages the
/// commits of neither, so it reports no ratified version for either.
fn seed_mislabelled_catalog_managed_entries() {
    let columns = [("id", json!("long"), "LONG")];
    let flagged = UnityTable {
        namespace: CATALOG_MANAGED_NAMESPACE,
        name: FLAGGED_PLAIN_TABLE,
        format: "DELTA",
        location: "s3://warehouse/unity_flagged_plain",
        columns: &columns,
        partitions: &[],
        name_mapped: false,
    };
    let ids = |ids: Vec<i64>| {
        encode_parquet(
            &RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(ids)) as _)])
                .expect("mislabelled entry batch"),
        )
    };
    write_delta_table(
        &flagged,
        &[DeltaDataFile {
            path: "part-0.parquet".into(),
            partition_values: json!({}),
            parquet: ids(vec![1, 2]),
            stats: json!({"numRecords": 2}),
        }],
    );
    register_unity_table_with_properties(
        &flagged,
        &[("delta.feature.catalogManaged", "supported")],
    );

    let unflagged = UnityTable {
        name: UNFLAGGED_CATALOG_MANAGED_TABLE,
        location: "s3://warehouse/unity_unflagged_catalog_managed",
        ..flagged
    };
    delete_fixture_prefix(unflagged.location);
    let parquet = ids(vec![1, 2]);
    put_fixture_object(
        &format!("{}/part-0.parquet", unflagged.location),
        parquet.clone(),
    );
    // delta_kernel refuses a catalog-managed log that does not enable In-Commit Timestamps.
    let log = [
        json!({"commitInfo": {"inCommitTimestamp": 1}}),
        json!({"protocol": {
            "minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["catalogManaged"],
            "writerFeatures": ["catalogManaged", "inCommitTimestamp"]
        }}),
        json!({"metaData": {
            "id": UNFLAGGED_CATALOG_MANAGED_TABLE, "format": {"provider": "parquet", "options": {}},
            "schemaString": json!({"type": "struct", "fields": [spark_field("id", &json!("long"))]})
                .to_string(),
            "partitionColumns": [], "configuration": {"delta.enableInCommitTimestamps": "true"},
            "createdTime": 1
        }}),
        json!({"add": {
            "path": "part-0.parquet", "partitionValues": {}, "size": parquet.len(),
            "modificationTime": 0, "dataChange": true
        }}),
    ];
    let log: Vec<String> = log.iter().map(Json::to_string).collect();
    put_fixture_object(
        &delta_first_commit_uri(unflagged.location),
        log.join("\n").into(),
    );
    register_unity_table(&unflagged);
}

/// Scenario: A Delta table read follows its log when its Unity Catalog entry names it catalog-managed wrongly
/// Scenario: A catalog-managed Delta table Unity Catalog reports no ratified version for is refused
#[test]
fn unity_delta_table_with_a_mislabelled_entry_follows_its_log() {
    setup();
    seed_catalog_managed_table();
    seed_mislabelled_catalog_managed_entries();
    let mut conn = exa_conn();
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(CATALOG_MANAGED_VS, CATALOG_MANAGED_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(CATALOG_MANAGED_CONN),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );
    let table = |name: &str| format!("{CATALOG_MANAGED_VS}.{}", name.to_uppercase());

    assert_eq!(
        sorted_ids(
            &mut conn,
            &format!("SELECT ID FROM {}", table(FLAGGED_PLAIN_TABLE))
        ),
        vec![1, 2]
    );
    assert_query_fails(
        &mut conn,
        &format!("SELECT ID FROM {}", table(UNFLAGGED_CATALOG_MANAGED_TABLE)),
        &[
            "declares the table catalog-managed",
            "Unity Catalog reports no ratified version",
        ],
    );

    conn.execute(&format!("DROP VIRTUAL SCHEMA {CATALOG_MANAGED_VS} CASCADE"));
}

/// Scenario: A narrow physical column binds to the current wider logical type and is cast per file
#[test]
fn unity_delta_type_widening_returns_the_widened_types_across_both_files() {
    setup();
    let mut conn = exa_conn();
    let table = table_ref("TYPE_WIDENING");

    let count = conn.query_scalar_i64(&format!("SELECT COUNT(*) FROM {table}"));
    assert_eq!(
        count, 2,
        "type_widening must carry exactly 2 rows, one from each of its two live \
         data files: {count}"
    );

    let timestamp = expected_timestamp_precision(&mut conn).declared_column_type;
    let cols = declared_types(&mut conn, VS_NAME, "TYPE_WIDENING");
    for (column, expected) in [
        ("BYTE_LONG", "DECIMAL(20,0)"),
        ("INT_LONG", "DECIMAL(20,0)"),
        ("FLOAT_DOUBLE", "DOUBLE"),
        ("BYTE_DOUBLE", "DOUBLE"),
        ("SHORT_DOUBLE", "DOUBLE"),
        ("INT_DOUBLE", "DOUBLE"),
        ("DECIMAL_DECIMAL_SAME_SCALE", "DECIMAL(20,2)"),
        ("DECIMAL_DECIMAL_GREATER_SCALE", "DECIMAL(20,5)"),
        ("BYTE_DECIMAL", "DECIMAL(4,1)"),
        ("SHORT_DECIMAL", "DECIMAL(6,1)"),
        ("INT_DECIMAL", "DECIMAL(11,1)"),
        ("LONG_DECIMAL", "DECIMAL(21,1)"),
        ("DATE_TIMESTAMP_NTZ", timestamp),
    ] {
        assert_col_type(&cols, column, expected);
    }

    let select_sql =
        format!("SELECT {TYPE_WIDENING_SUPPORTED_COLUMNS} FROM {table} ORDER BY INT_LONG");
    let pushed = explain_virtual_sql(&mut conn, &select_sql);
    assert!(
        pushed.contains(SCAN_SCRIPT_NAME),
        "the eleven-column projection must drive the scan UDF, not an \
         unaccelerated fallback: {pushed}"
    );

    let rows = conn.query_columns(&select_sql);
    assert_eq!(rows.len(), 11, "expected 11 projected columns: {rows:?}");
    assert_eq!(
        rows[0].len(),
        2,
        "expected both the pre- and post-widening rows, not one skipped or \
         failed: {rows:?}"
    );

    const PRE: usize = 0;
    const POST: usize = 1;

    assert_eq!(
        parse_int(&rows[0][PRE]),
        1,
        "pre-widening BYTE_LONG must be its real logged value, not NULL: {rows:?}"
    );
    assert_eq!(
        parse_int(&rows[0][POST]),
        9_223_372_036_854_775_807,
        "post-widening BYTE_LONG must hold a value no 32-bit width could \
         represent: {rows:?}"
    );

    assert_eq!(
        parse_int(&rows[1][PRE]),
        2,
        "pre-widening INT_LONG must be its real logged value, not NULL: {rows:?}"
    );
    assert_eq!(
        parse_int(&rows[1][POST]),
        9_223_372_036_854_775_807,
        "post-widening INT_LONG must hold a value no 32-bit width could \
         represent: {rows:?}"
    );

    let pre_widening_float = parse_numeric(&rows[2][PRE]);
    assert!(
        (pre_widening_float - f64::from(3.4f32)).abs() < 1e-9,
        "pre-widening FLOAT_DOUBLE must be the stored 32-bit float's exact double \
         expansion, not the decimal literal 3.4: {pre_widening_float}"
    );

    for (index, column, expected_pre) in [
        (3, "BYTE_DOUBLE", 5.0),
        (4, "SHORT_DOUBLE", 6.0),
        (5, "INT_DOUBLE", 7.0),
    ] {
        let pre = parse_numeric(&rows[index][PRE]);
        assert!(
            (pre - expected_pre).abs() < 1e-9,
            "pre-widening {column} must be its real logged value, not NULL: {pre}"
        );
        let post = parse_numeric(&rows[index][POST]);
        assert!(
            (post - 1.234_567_890_123_f64).abs() < 1e-9,
            "post-widening {column} must hold a fractional value no integral \
             width could represent: {post}"
        );
    }

    assert_eq!(
        value_to_string(&rows[6][PRE]),
        "123.45",
        "pre-widening DECIMAL_DECIMAL_SAME_SCALE must be its real logged value, \
         not NULL: {rows:?}"
    );
    assert_eq!(
        value_to_string(&rows[6][POST]),
        "12345678901234.56",
        "post-widening DECIMAL_DECIMAL_SAME_SCALE must hold a value no narrower \
         decimal precision could represent: {rows:?}"
    );

    assert_eq!(
        value_to_string(&rows[7][PRE]),
        "67.89",
        "pre-widening DECIMAL_DECIMAL_GREATER_SCALE must prove the \
         decimal(10,2) -> decimal(20,5) RESCALE, not a re-tag: re-reading the \
         stored unscaled 6789 at scale 5 would render 0.06789: {rows:?}"
    );
    assert_eq!(
        value_to_string(&rows[7][POST]),
        "12345678901.23456",
        "post-widening DECIMAL_DECIMAL_GREATER_SCALE must keep all five \
         fractional digits its widened scale allows: {rows:?}"
    );

    assert_eq!(
        value_to_string(&rows[8][PRE]),
        "3",
        "pre-widening INT_DECIMAL must be its real logged value, not NULL: {rows:?}"
    );
    assert_eq!(
        value_to_string(&rows[9][PRE]),
        "4",
        "pre-widening LONG_DECIMAL must be its real logged value, not NULL: {rows:?}"
    );
    assert_eq!(
        value_to_string(&rows[9][POST]),
        "123456789012345678.9",
        "post-widening LONG_DECIMAL must hold a value no narrower decimal width \
         could represent: {rows:?}"
    );

    let pre_widening_timestamp = rows[10][PRE].as_str().unwrap_or("");
    assert!(
        pre_widening_timestamp.starts_with("2024-09-09 00:00:00"),
        "pre-widening DATE_TIMESTAMP_NTZ must be the midnight instant of its \
         logged date, not NULL: {pre_widening_timestamp}"
    );

    for (column, delta_name, from_type, to_type) in [
        ("BYTE_DECIMAL", "byte_decimal", "byte", "decimal(4,1)"),
        ("SHORT_DECIMAL", "short_decimal", "short", "decimal(6,1)"),
    ] {
        let sql = format!("SELECT {column} FROM {table}");
        let msg = error_text(&conn.try_execute(&sql), &sql);
        assert!(
            msg.contains(delta_name)
                && msg.contains(&format!("'{from_type}'"))
                && msg.contains(to_type),
            "{column}'s refusal must name its Delta column and both its Delta \
             types: {msg}"
        );
        assert!(
            !msg.to_lowercase().contains("lhadminsecret123"),
            "{column}'s error text must not contain a credential value: {msg}"
        );
    }
}

/// `binary_col` of the vendored, column-mapped `stats_all_types`, ordered by `int_col`.
const STATS_ALL_TYPES_BINARY_COL_TEXT: [Option<&str>; 4] =
    [Some("010203"), Some("070809"), Some("040506"), None];

const STATS_ALL_TYPES_MAPPABLE_COLUMNS: &str = "BYTE_COL, SHORT_COL, INT_COL, LONG_COL, FLOAT_COL, DOUBLE_COL, DATE_COL, \
     TIMESTAMP_COL, TIMESTAMP_NTZ_COL, STRING_COL, DECIMAL_COL, BOOLEAN_COL, ARRAY_COL, \
     MAP_COL, NESTED_STRUCT";

/// Scenario: Every Delta type Exasol represents natively maps to its own Arrow tag
/// Scenario: Unity Catalog Spark column types map to Exasol types sufficient for listing
#[test]
fn unity_delta_varied_types_return_their_expected_exasol_types_and_values() {
    setup();
    let mut conn = exa_conn();
    let table = table_ref("STATS_ALL_TYPES");

    let count = conn.query_scalar_i64(&format!("SELECT COUNT(*) FROM {table}"));
    assert_eq!(
        count, 4,
        "stats_all_types must carry exactly 4 rows: {count}"
    );

    let timestamp = expected_timestamp_precision(&mut conn).declared_column_type;
    let cols = declared_types(&mut conn, VS_NAME, "STATS_ALL_TYPES");
    for (column, expected) in [
        ("BYTE_COL", "DECIMAL(3,0)"),
        ("SHORT_COL", "DECIMAL(5,0)"),
        ("INT_COL", "DECIMAL(10,0)"),
        ("LONG_COL", "DECIMAL(20,0)"),
        ("FLOAT_COL", "DOUBLE"),
        ("DOUBLE_COL", "DOUBLE"),
        ("DATE_COL", "DATE"),
        ("TIMESTAMP_COL", timestamp),
        ("TIMESTAMP_NTZ_COL", timestamp),
        ("STRING_COL", "VARCHAR(2000000)"),
        ("DECIMAL_COL", "DECIMAL(10,2)"),
        ("BOOLEAN_COL", "BOOLEAN"),
        ("ARRAY_COL", "VARCHAR(2000000)"),
        ("MAP_COL", "VARCHAR(2000000)"),
        ("NESTED_STRUCT", "VARCHAR(2000000)"),
    ] {
        assert_col_type(&cols, column, expected);
    }

    let select_sql = format!("SELECT {STATS_ALL_TYPES_MAPPABLE_COLUMNS} FROM {table}");
    let pushed = explain_virtual_sql(&mut conn, &select_sql);
    assert!(
        pushed.contains(SCAN_SCRIPT_NAME),
        "the mappable-column projection must drive the scan UDF, not an \
         unaccelerated fallback: {pushed}"
    );

    let rows = conn.query_columns(&select_sql);
    assert_eq!(rows.len(), 15, "expected 15 projected columns: {rows:?}");
    assert_eq!(rows[0].len(), 4, "expected 4 rows: {rows:?}");

    let byte_non_null: Vec<i64> = rows[0]
        .iter()
        .filter(|v| !v.is_null())
        .map(parse_int)
        .collect();
    assert_eq!(
        byte_non_null.len(),
        3,
        "BYTE_COL must carry 3 real logged values and 1 NULL, not be silently \
         NULLed by a missing mapping: {:?}",
        rows[0]
    );

    let short_non_null: Vec<i64> = rows[1]
        .iter()
        .filter(|v| !v.is_null())
        .map(parse_int)
        .collect();
    assert_eq!(
        short_non_null.len(),
        3,
        "SHORT_COL must carry 3 real logged values and 1 NULL, not be silently \
         NULLed by a missing mapping: {:?}",
        rows[1]
    );

    let canonical_json = |cell: &serde_json::Value| -> Option<String> {
        cell.as_str().map(|text| {
            let parsed: serde_json::Value = serde_json::from_str(text)
                .unwrap_or_else(|e| panic!("must parse as JSON: {e}: {text}"));
            serde_json::to_string(&parsed).expect("re-serializing a parsed value cannot fail")
        })
    };

    let array_col = &rows[12];
    let mut rendered: Vec<Option<String>> = array_col.iter().map(canonical_json).collect();
    rendered.sort();
    let mut expected_array = vec![
        None,
        canonical_json(&serde_json::json!("[1,2,3]")),
        canonical_json(&serde_json::json!("[4,5]")),
        canonical_json(&serde_json::json!("[6]")),
    ];
    expected_array.sort();
    assert_eq!(
        rendered, expected_array,
        "ARRAY_COL must render each populated array as a strict-JSON array of \
         bare numbers, not the old Arrow display rendering, and keep a NULL \
         array NULL: {array_col:?}"
    );

    let map_col = &rows[13];
    let mut rendered_map: Vec<Option<String>> = map_col.iter().map(canonical_json).collect();
    rendered_map.sort();
    let mut expected_map = vec![
        None,
        canonical_json(&serde_json::json!(r#"{"key1":100}"#)),
        canonical_json(&serde_json::json!(r#"{"key2":200,"key3":300}"#)),
        canonical_json(&serde_json::json!(r#"{"key4":400}"#)),
    ];
    expected_map.sort();
    assert_eq!(
        rendered_map, expected_map,
        "MAP_COL must render each populated row as a JSON object keyed by its \
         own string keys, and keep a NULL map NULL: {map_col:?}"
    );

    let nested_struct = &rows[14];
    for cell in nested_struct.iter().filter_map(|v| v.as_str()) {
        assert!(
            !cell.contains("col-"),
            "NESTED_STRUCT must never surface a col- prefixed physical name: {cell}"
        );
    }
    let mut rendered_struct: Vec<Option<String>> =
        nested_struct.iter().map(canonical_json).collect();
    rendered_struct.sort();
    let mut expected_struct = vec![
        None,
        canonical_json(&serde_json::json!(
            r#"{"inner_int":10,"inner_string":"nested_a","inner_double":1.1}"#
        )),
        canonical_json(&serde_json::json!(
            r#"{"inner_int":50,"inner_string":"nested_c","inner_double":5.5}"#
        )),
        canonical_json(&serde_json::json!(
            r#"{"inner_int":30,"inner_string":null,"inner_double":3.3}"#
        )),
    ];
    expected_struct.sort();
    assert_eq!(
        rendered_struct, expected_struct,
        "NESTED_STRUCT must render each populated row keyed by the LOGICAL inner \
         names, a NULL member as SQL NULL's JSON counterpart, and a NULL struct \
         cell as SQL NULL: {nested_struct:?}"
    );
}

/// Scenario: A catalog-declared DECIMAL outside Exasol's DECIMAL domain falls back to VARCHAR
/// Scenario: Unity Catalog Spark column types map to Exasol types sufficient for listing
/// Scenario: An incompatible Unity Catalog column type is declared as VARCHAR rather than failing
/// Scenario: A binary column reads as lowercase hex on every source
#[test]
fn unity_delta_extra_types_declare_and_return_their_mapped_values() {
    setup();
    let mut conn = exa_conn();
    assert_type_matrix(
        &mut conn,
        VS_NAME,
        "DELTA_EXTRA_TYPES",
        &[
            reads("ID", "DECIMAL(20,0)", ALL_TYPES_IDS_TEXT),
            reads("C_DECIMAL_10_2", "DECIMAL(10,2)", DECIMAL_10_2_VALUES_TEXT),
            reads("C_DECIMAL_18_0", "DECIMAL(18,0)", DECIMAL_18_0_VALUES_TEXT),
            reads("C_DECIMAL_36_6", "DECIMAL(36,6)", DECIMAL_36_6_VALUES_TEXT),
            reads("C_DECIMAL_38_10", VARCHAR_JSON, DECIMAL_38_10_VALUES_TEXT),
            reads("C_BINARY", VARCHAR_JSON, BINARY_VALUES_TEXT),
            reads("C_STRUCT_BINARY", VARCHAR_JSON, STRUCT_BINARY_VALUES_TEXT),
            reads("C_MAP_BINARY", VARCHAR_JSON, BINARY_MAP_VALUES_TEXT),
        ],
    );
    assert_decimal_orders_numerically(&mut conn, VS_NAME, "DELTA_EXTRA_TYPES", "C_DECIMAL_18_0");
}

/// Scenario: A binary column reads as lowercase hex on every source
/// Scenario: A filter on a binary column selects what native Exasol selects over the hex text
#[test]
fn unity_delta_binary_columns_read_and_filter_as_lowercase_hex() {
    setup();
    let mut conn = exa_conn();
    let extra_types = table_ref("DELTA_EXTRA_TYPES");

    assert_binary_columns_match_native_copy(&mut conn, &extra_types, &["C_BINARY"], &[]);
    assert_hex_literal_compares_bytes(&mut conn, &extra_types, "C_BINARY", "00abff");

    let column_mapped = table_ref("STATS_ALL_TYPES");
    assert_text_columns(
        &mut conn,
        &format!("SELECT BINARY_COL FROM {column_mapped} ORDER BY INT_COL"),
        &[STATS_ALL_TYPES_BINARY_COL_TEXT],
    );
    assert_text_columns(
        &mut conn,
        &format!(
            "SELECT BINARY_COL FROM {column_mapped} \
             WHERE BINARY_COL = '010203' OR BINARY_COL > '040506' ORDER BY BINARY_COL"
        ),
        &[[Some("010203"), Some("070809")]],
    );
}

/// Scenario: Pruning reaches every request shape and changes no result end to end
#[test]
fn unity_delta_pruned_queries_return_unchanged_rows() {
    setup();
    let mut conn = exa_conn();

    let partitioned = conn.query_columns(&format!(
        "SELECT LETTER, \"NUMBER\" FROM {}",
        table_ref("BASIC_PARTITIONED")
    ));
    let all_partitioned: Vec<(Option<String>, i64)> = partitioned[0]
        .iter()
        .zip(partitioned[1].iter())
        .map(|(letter, number)| (letter.as_str().map(str::to_string), parse_int(number)))
        .collect();
    assert_eq!(
        all_partitioned.len(),
        6,
        "basic_partitioned's six files hold six rows: {all_partitioned:?}"
    );

    let mut expected_letter_a: Vec<(Option<String>, i64)> = all_partitioned
        .iter()
        .filter(|(letter, _)| letter.as_deref() == Some("a"))
        .cloned()
        .collect();
    expected_letter_a.sort_by_key(|a| a.1);
    assert_eq!(
        expected_letter_a.len(),
        2,
        "letter 'a' must cover exactly 2 rows in the unfiltered scan: {expected_letter_a:?}"
    );
    let letter_a = conn.query_columns(&format!(
        "SELECT LETTER, \"NUMBER\" FROM {} WHERE LETTER = 'a'",
        table_ref("BASIC_PARTITIONED")
    ));
    let mut actual_letter_a: Vec<(Option<String>, i64)> = letter_a[0]
        .iter()
        .zip(letter_a[1].iter())
        .map(|(letter, number)| (letter.as_str().map(str::to_string), parse_int(number)))
        .collect();
    actual_letter_a.sort_by_key(|a| a.1);
    assert_eq!(
        actual_letter_a, expected_letter_a,
        "the partition predicate LETTER = 'a' must return the same rows pruning \
         inert would: {actual_letter_a:?}"
    );

    let stats = conn.query_columns(&format!(
        "SELECT ID, \"VALUE\" FROM {}",
        table_ref("MULTI_PART_STATS")
    ));
    let all_stats: Vec<(i64, Option<String>)> = stats[0]
        .iter()
        .zip(stats[1].iter())
        .map(|(id, value)| (parse_int(id), value.as_str().map(str::to_string)))
        .collect();
    assert_eq!(
        all_stats.len(),
        5,
        "multi_part_stats' five active data files hold five rows: {all_stats:?}"
    );

    let mut expected_id_le_2: Vec<(i64, Option<String>)> = all_stats
        .iter()
        .filter(|(id, _)| *id <= 2)
        .cloned()
        .collect();
    expected_id_le_2.sort_by_key(|a| a.0);
    assert_eq!(
        expected_id_le_2.len(),
        2,
        "ID <= 2 must cover exactly 2 rows in the unfiltered scan: {expected_id_le_2:?}"
    );
    let id_le_2 = conn.query_columns(&format!(
        "SELECT ID, \"VALUE\" FROM {} WHERE ID <= 2",
        table_ref("MULTI_PART_STATS")
    ));
    let mut actual_id_le_2: Vec<(i64, Option<String>)> = id_le_2[0]
        .iter()
        .zip(id_le_2[1].iter())
        .map(|(id, value)| (parse_int(id), value.as_str().map(str::to_string)))
        .collect();
    actual_id_le_2.sort_by_key(|a| a.0);
    assert_eq!(
        actual_id_le_2, expected_id_le_2,
        "the range predicate ID <= 2 must return the same rows pruning inert \
         would: {actual_id_le_2:?}"
    );

    let expected_id_eq_3: Vec<(i64, Option<String>)> = all_stats
        .iter()
        .filter(|(id, _)| *id == 3)
        .cloned()
        .collect();
    assert_eq!(
        expected_id_eq_3.len(),
        1,
        "ID = 3 must cover exactly 1 row in the unfiltered scan: {expected_id_eq_3:?}"
    );
    let id_eq_3 = conn.query_columns(&format!(
        "SELECT ID, \"VALUE\" FROM {} WHERE ID = 3",
        table_ref("MULTI_PART_STATS")
    ));
    let actual_id_eq_3: Vec<(i64, Option<String>)> = id_eq_3[0]
        .iter()
        .zip(id_eq_3[1].iter())
        .map(|(id, value)| (parse_int(id), value.as_str().map(str::to_string)))
        .collect();
    assert_eq!(
        actual_id_eq_3, expected_id_eq_3,
        "the equality ID = 3 must return the same row pruning inert would: \
         {actual_id_eq_3:?}"
    );

    let no_match_count = conn.query_row_count(&format!(
        "SELECT LETTER, \"NUMBER\" FROM {} WHERE LETTER = 'z'",
        table_ref("BASIC_PARTITIONED")
    ));
    assert_eq!(
        no_match_count, 0,
        "a predicate matching no partition file must return zero rows, not an error"
    );

    let expected_mix: Vec<(i64, Option<String>)> = all_stats
        .iter()
        .filter(|(id, value)| *id == 3 && value.as_deref().is_some_and(|v| v.starts_with("value_")))
        .cloned()
        .collect();
    assert_eq!(
        expected_mix.len(),
        1,
        "the equality-plus-LIKE mix must cover exactly 1 row in the unfiltered \
         scan: {expected_mix:?}"
    );
    let mix = conn.query_columns(&format!(
        "SELECT ID, \"VALUE\" FROM {} WHERE ID = 3 AND \"VALUE\" LIKE 'value_%'",
        table_ref("MULTI_PART_STATS")
    ));
    let actual_mix: Vec<(i64, Option<String>)> = mix[0]
        .iter()
        .zip(mix[1].iter())
        .map(|(id, value)| (parse_int(id), value.as_str().map(str::to_string)))
        .collect();
    assert_eq!(
        actual_mix, expected_mix,
        "the equality-plus-LIKE mix must return exactly what both predicates \
         together select, even though only the equality drove file pruning: \
         {actual_mix:?}"
    );

    // The same predicates as an aggregate and on the legs of a join.
    let partitioned = table_ref("BASIC_PARTITIONED");
    let stats = table_ref("MULTI_PART_STATS");
    assert_eq!(
        conn.query_scalar_i64(&format!(
            "SELECT COUNT(*) FROM {partitioned} WHERE LETTER = 'a'"
        )),
        expected_letter_a.len() as i64,
        "COUNT(*) over LETTER = 'a' must count the rows the unfiltered scan holds"
    );
    assert_eq!(
        conn.query_scalar_i64(&format!("SELECT SUM(ID) FROM {stats} WHERE ID <= 2")),
        expected_id_le_2.iter().map(|(id, _)| id).sum::<i64>(),
        "SUM(ID) over ID <= 2 must sum the rows the unfiltered scan holds"
    );
    let expected_join: Vec<i64> = expected_id_le_2
        .iter()
        .map(|(id, _)| *id)
        .filter(|id| expected_letter_a.iter().any(|(_, number)| number == id))
        .collect();
    assert_eq!(
        expected_join.len(),
        1,
        "the two predicates together must match a strict subset of each side: {expected_join:?}"
    );
    assert_eq!(
        sorted_ids(
            &mut conn,
            &format!(
                "SELECT s.ID FROM {partitioned} p JOIN {stats} s ON p.\"NUMBER\" = s.ID \
                 WHERE p.LETTER = 'a' AND s.ID <= 2"
            )
        ),
        expected_join,
        "the join must return the rows both unfiltered scans pair under the two predicates"
    );
}

/// Scenario: Pruning reaches every request shape and changes no result end to end
/// Scenario: A pushdown request under the Unity Catalog kind is planned as a Delta scan
#[test]
fn unity_delta_pruned_pushdown_sql_carries_fewer_files_and_drives_the_scan_udf() {
    setup();
    let mut conn = exa_conn();

    // Partition pruning on basic_partitioned, then min/max stats pruning on multi_part_stats.
    for (table, filter, all_files, kept_files) in [
        ("BASIC_PARTITIONED", "LETTER = 'a'", 6, 2),
        ("MULTI_PART_STATS", "ID <= 2", 5, 2),
    ] {
        let unfiltered =
            pushed_data_files(&mut conn, &format!("SELECT * FROM {}", table_ref(table)));
        assert_eq!(
            unfiltered.len(),
            all_files,
            "{table} must embed all {all_files} active files unfiltered, got {unfiltered:?}"
        );
        let kept = pushed_data_files(
            &mut conn,
            &format!("SELECT * FROM {} WHERE {filter}", table_ref(table)),
        );
        assert_eq!(
            kept.len(),
            kept_files,
            "{filter} must embed exactly its own {kept_files} of {table}'s {all_files} active \
             files, never zero, got {kept:?}"
        );
        assert!(
            kept.iter().all(|file| unfiltered.contains(file)),
            "the kept files must be a subset of the unfiltered ones: {kept:?} vs {unfiltered:?}"
        );
    }

    // The same predicates as an aggregate and on the legs of a join. A join leg keeps only the
    // files its own predicate matches, and all of its files when only the other leg is filtered.
    let partitioned = table_ref("BASIC_PARTITIONED");
    let stats = table_ref("MULTI_PART_STATS");
    let join =
        format!("SELECT p.LETTER, s.ID FROM {partitioned} p JOIN {stats} s ON p.\"NUMBER\" = s.ID");
    for (sql, partitioned_files, stats_files) in [
        (
            format!("SELECT COUNT(*) FROM {partitioned} WHERE LETTER = 'a'"),
            2,
            0,
        ),
        (format!("SELECT SUM(ID) FROM {stats} WHERE ID <= 2"), 0, 2),
        (format!("{join} WHERE p.LETTER = 'a' AND s.ID <= 2"), 2, 2),
        (format!("{join} WHERE p.LETTER = 'a'"), 2, 5),
        (format!("{join} WHERE s.ID <= 2"), 6, 2),
    ] {
        let files = pushed_data_files(&mut conn, &sql);
        // Only basic_partitioned's files sit in a `letter=<value>` directory.
        let of_partitioned = files.iter().filter(|file| file.contains("letter=")).count();
        assert_eq!(
            (of_partitioned, files.len() - of_partitioned),
            (partitioned_files, stats_files),
            "{sql} must embed {partitioned_files} files of basic_partitioned and {stats_files} \
             of multi_part_stats, got {files:?}"
        );
    }
}

/// Scenario: Partition columns come from the catalog and partition values from the file paths
/// Scenario: A partition column's note carries its position among the partition columns
/// Scenario: A Unity Catalog or Glue table is planned by the format its catalog reports
#[test]
fn unity_parquet_table_is_listed_and_returns_its_rows_and_partition_values() {
    setup();
    let mut conn = exa_conn();

    assert!(
        enumerated_table_names(&mut conn, VS_NAME).contains(&"SALES_PARQUET".to_string()),
        "createVirtualSchema must enumerate 'sales_parquet'"
    );
    assert_eq!(
        declared_types(&mut conn, VS_NAME, "SALES_PARQUET"),
        pairs(&[
            ("ID", "DECIMAL(20,0)"),
            ("AMOUNT", "DOUBLE"),
            ("YEAR", "DECIMAL(10,0)"),
            ("REGION", VARCHAR_JSON),
        ]),
        "Parquet columns must precede partition columns, in declared order"
    );
    assert_eq!(
        partition_positions(&column_adapter_notes(&mut conn, VS_NAME, "SALES_PARQUET")),
        [
            ("AMOUNT", None),
            ("ID", None),
            ("REGION", Some(1)),
            ("YEAR", Some(0))
        ],
        "CREATE records each partition column at its partition_index"
    );

    let cols = conn.query_columns(&format!(
        "SELECT ID, AMOUNT, \"YEAR\", REGION FROM {} ORDER BY ID",
        table_ref("SALES_PARQUET")
    ));
    let rows: Vec<(i64, f64, i64, String)> = (0..cols[0].len())
        .map(|row| {
            (
                parse_int(&cols[0][row]),
                parse_numeric(&cols[1][row]),
                parse_int(&cols[2][row]),
                value_to_string(&cols[3][row]),
            )
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            (1, 100.0, 2024, "eu".to_string()),
            (2, 200.0, 2024, "eu".to_string()),
            (3, 300.0, 2024, "us".to_string()),
            (4, 400.0, 2025, "eu".to_string()),
        ],
        "each row must carry its own file's YEAR and REGION directory values"
    );

    let filtered = conn.query_scalar_i64(&format!(
        "SELECT COUNT(*) FROM {} WHERE REGION = 'eu' AND \"YEAR\" = 2024",
        table_ref("SALES_PARQUET")
    ));
    assert_eq!(
        filtered, 2,
        "a partition-column filter must match exactly year=2024/region=eu"
    );
}

/// Scenario: The logical schema is the catalog's declared column list
/// Scenario: Unity Catalog Spark column types map to Exasol types sufficient for listing
/// Scenario: An incompatible Unity Catalog column type is declared as VARCHAR rather than failing
#[test]
fn unity_parquet_all_types_declare_and_return_their_mapped_values() {
    setup();
    let mut conn = exa_conn();
    let timestamp = expected_timestamp_precision(&mut conn).declared_column_type;
    assert_type_matrix(
        &mut conn,
        VS_NAME,
        "ALL_TYPES_PARQUET",
        &[
            reads("ID", "DECIMAL(20,0)", ALL_TYPES_IDS_TEXT),
            reads("C_BYTE", "DECIMAL(3,0)", INT8_VALUES_TEXT),
            reads("C_SHORT", "DECIMAL(5,0)", INT16_VALUES_TEXT),
            reads("C_INT", "DECIMAL(10,0)", INT32_VALUES_TEXT),
            reads("C_FLOAT", "DOUBLE", FLOAT32_VALUES_TEXT),
            reads("C_BOOLEAN", "BOOLEAN", BOOLEAN_VALUES_TEXT),
            reads("C_STRING", VARCHAR_JSON, TEXT_VALUES_TEXT),
            reads("C_DECIMAL_10_2", "DECIMAL(10,2)", DECIMAL_10_2_VALUES_TEXT),
            reads("C_DECIMAL_18_0", "DECIMAL(18,0)", DECIMAL_18_0_VALUES_TEXT),
            reads("C_DECIMAL_36_6", "DECIMAL(36,6)", DECIMAL_36_6_VALUES_TEXT),
            reads("C_DECIMAL_38_10", VARCHAR_JSON, DECIMAL_38_10_VALUES_TEXT),
            reads("C_DATE", "DATE", DATE_VALUES_TEXT),
            reads("C_TIMESTAMP", timestamp, TIMESTAMP_VALUES_TEXT),
            reads("C_TIMESTAMP_NTZ", timestamp, TIMESTAMP_VALUES_TEXT),
            reads("C_BINARY", VARCHAR_JSON, BINARY_VALUES_TEXT),
            reads("C_ARRAY", VARCHAR_JSON, INT_LIST_VALUES_TEXT),
            reads(
                "C_MAP",
                VARCHAR_JSON,
                [Some(r#"{"k1":1,"k2":2}"#), Some("{}"), None],
            ),
            reads(
                "C_STRUCT",
                VARCHAR_JSON,
                [
                    Some(r#"{"a":1,"b":"x"}"#),
                    Some(r#"{"a":2,"b":null}"#),
                    None,
                ],
            ),
            reads("C_STRUCT_BINARY", VARCHAR_JSON, STRUCT_BINARY_VALUES_TEXT),
            refuses(
                "C_VARIANT",
                VARCHAR_JSON,
                &["column 'c_variant'", "type 'variant'"],
            ),
        ],
    );
    assert_decimal_orders_numerically(&mut conn, VS_NAME, "ALL_TYPES_PARQUET", "C_DECIMAL_18_0");

    let notes = column_adapter_notes(&mut conn, VS_NAME, "ALL_TYPES_PARQUET");
    let refused: Vec<&str> = notes
        .iter()
        .filter(|(_, note)| !note["refused"].is_null())
        .map(|(column, _)| column.as_str())
        .collect();
    assert_eq!(
        refused,
        ["C_VARIANT"],
        "CREATE records each refusal in its column's note"
    );
}

/// Scenario: Vended and static credentials resolve the same scan
#[test]
fn unity_parquet_planning_agrees_under_vended_and_static_credentials() {
    setup();
    let mut conn = exa_conn();

    let rows = vended_and_static_rows_agree(&mut conn, "SALES_PARQUET");
    let mut ids: Vec<i64> = conn
        .query_columns(&format!("SELECT ID FROM {VS_VENDED_NAME}.SALES_PARQUET"))[0]
        .iter()
        .map(parse_int)
        .collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        [1, 2, 3, 4],
        "sales_parquet's three files hold ids 1 to 4 on the vended path: {rows:?}"
    );
}

fn copy_ref(table: &str) -> String {
    format!("{COPY_VS_NAME}.{table}")
}

/// Scenario: Every declared column carries its source shape in its adapterNotes
#[test]
fn unity_delta_and_parquet_columns_persist_source_notes() {
    setup();
    let mut conn = exa_conn();

    for table in ["CM_NAME_MODE", "STATS_ALL_TYPES", "SALES_PARQUET"] {
        let notes = column_adapter_notes(&mut conn, VS_NAME, table);
        assert_eq!(
            notes.len(),
            declared_types(&mut conn, VS_NAME, table).len(),
            "{table}: every column carries a note"
        );
        for (column, note) in &notes {
            assert!(
                note["sourceType"]["arrow_type"].is_string(),
                "{table}.{column}: {note}"
            );
        }
    }
}

/// Scenario: Create virtual schema declares each Delta column from its type_json and the table's column-mapping mode property
#[test]
fn unity_create_declares_delta_columns_from_catalog_metadata() {
    setup();
    let mut conn = exa_conn();
    let name_mode = column_adapter_notes(&mut conn, VS_NAME, "CM_NAME_MODE");
    let id_mode = column_adapter_notes(&mut conn, VS_NAME, "CM_ID_MODE");
    let partitioned = column_adapter_notes(&mut conn, VS_NAME, "BASIC_PARTITIONED");

    let key = |note: &Json| {
        let source_type = &note["sourceType"];
        (
            source_type["field_id"].clone(),
            source_type["physical_name"].clone(),
        )
    };
    assert_eq!(
        key(note_of(&name_mode, "ID")),
        (
            Json::Null,
            json!("col-80396d42-d765-483e-b86e-7ac1e13ef88c")
        ),
        "name mode records the physical name alone"
    );
    assert_eq!(
        key(note_of(&id_mode, "ID")),
        (json!(1), Json::Null),
        "id mode records the field id alone"
    );
    for (column, note) in &partitioned {
        assert_eq!(
            key(note),
            (Json::Null, Json::Null),
            "{column}: no mode, no key"
        );
    }
    assert_eq!(note_of(&partitioned, "LETTER")["partition"], 0);
    assert_eq!(note_of(&partitioned, "NUMBER").get("partition"), None);
    assert_eq!(
        declared_types(&mut conn, VS_NAME, "CM_NAME_MODE"),
        pairs(&[
            ("ID", "DECIMAL(20,0)"),
            ("NAME", "VARCHAR(2000000)"),
            ("VALUE", "DOUBLE"),
        ])
    );
}

/// Scenario: Enumeration names tables through the shared fold and stops at catalog metadata
#[test]
fn unity_create_declares_a_delta_table_whose_location_holds_no_log() {
    setup();
    let mut conn = exa_conn();

    assert_eq!(
        declared_types(&mut conn, COPY_VS_NAME, "NO_LOG"),
        pairs(&[
            ("LETTER", "VARCHAR(2000000)"),
            ("NUMBER", "DECIMAL(20,0)"),
            ("A_FLOAT", "DOUBLE"),
        ]),
        "CREATE declares the table from catalog metadata without reading a log"
    );
    assert_eq!(
        note_of(
            &column_adapter_notes(&mut conn, COPY_VS_NAME, "NO_LOG"),
            "LETTER"
        )["partition"],
        0
    );
    assert_query_fails(
        &mut conn,
        &format!("SELECT \"NUMBER\" FROM {}", copy_ref("NO_LOG")),
        &["no-log-here"],
    );
}

/// Scenario: A Delta column whose column-mapping metadata is unusable is refused in its note and the table stays listed
#[test]
fn unity_unusable_column_mapping_metadata_refuses_only_its_column() {
    setup();
    let mut conn = exa_conn();
    let unannotated = "VALUE_WITHOUT_PHYSICAL_NAME";

    let tables = enumerated_table_names(&mut conn, COPY_VS_NAME);
    for table in [unannotated, "LABEL_MODE"] {
        assert!(
            tables.iter().any(|t| t == table),
            "{table} is listed: {tables:?}"
        );
    }

    let rows = conn.query_columns(&format!("SELECT ID, NAME FROM {}", copy_ref(unannotated)));
    assert_eq!(
        rows[0].len(),
        3,
        "the other columns stay queryable: {rows:?}"
    );
    let refused = &["'value'", "Name-mode", "delta.columnMapping.physicalName"];
    assert_query_fails(
        &mut conn,
        &format!("SELECT \"VALUE\" FROM {}", copy_ref(unannotated)),
        refused,
    );
    let label = query_error(
        &mut conn,
        &format!("SELECT ID FROM {}", copy_ref("LABEL_MODE")),
    );
    assert!(
        label.contains("'label'") && label.contains("'id'"),
        "{label}"
    );
    assert!(
        !label.contains(&local_stack_connection_password().secret_key),
        "{label}"
    );
}

/// Scenario: The client carries each table's properties verbatim from the list sweep and the single-table load
#[test]
fn unity_column_mapping_property_reaches_create_and_scoped_refresh() {
    setup();
    let mut conn = exa_conn();
    const VS: &str = "UNITY_PROPERTIES_VS";
    // A fresh schema, so CREATE's list sweep is observed before any scoped refresh reloads it.
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(VS, UNITY_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name("UNITY_PROPERTIES_CREDS"),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );

    // Only the `delta.columnMapping.mode = name` property selects the physical-name binding.
    let name_mode_effect = |conn: &mut ExaConn, path: &str| {
        let notes = column_adapter_notes(conn, VS, "CM_NAME_MODE");
        assert_eq!(
            note_of(&notes, "ID")["sourceType"]["physical_name"],
            json!("col-80396d42-d765-483e-b86e-7ac1e13ef88c"),
            "after {path}, ID must bind by the physical name name mode selects"
        );
        let cols = conn.query_columns(&format!(
            "SELECT ID, NAME, \"VALUE\" FROM {VS}.CM_NAME_MODE ORDER BY ID"
        ));
        assert!(
            !cols[0].is_empty() && cols.iter().all(|col| col.iter().all(|v| !v.is_null())),
            "after {path}, cm_name_mode must return rows with every logical column filled: {cols:?}"
        );
        cols
    };
    let after_create = name_mode_effect(&mut conn, "CREATE");
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS} REFRESH TABLES CM_NAME_MODE"
    ));
    let after_refresh = name_mode_effect(&mut conn, "REFRESH TABLES CM_NAME_MODE");
    assert_eq!(
        after_refresh, after_create,
        "the single-table load must declare cm_name_mode as the list sweep did"
    );

    conn.execute(&format!("DROP VIRTUAL SCHEMA {VS} CASCADE"));
}

/// Scenario: Include and exclude patterns choose the exposed tables, and exclude wins
#[test]
fn unity_table_include_narrows_the_list_sweep() {
    setup();
    let mut conn = exa_conn();
    const VS: &str = "UNITY_TABLE_FILTER_VS";
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(VS, UNITY_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name("UNITY_TABLE_FILTER_CREDS")
            .with_property("TABLE_INCLUDE", "CM_NAME_MODE"),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );

    assert_eq!(
        enumerated_table_names(&mut conn, VS),
        ["CM_NAME_MODE"],
        "TABLE_INCLUDE must narrow the Unity Catalog list sweep to the one matching table"
    );

    conn.execute(&format!("DROP VIRTUAL SCHEMA {VS} CASCADE"));
}

/// Its own schema, so deleting its one table through the Unity REST API touches no shared fixture.
const DELETED_TABLE_NAMESPACE: &str = "unity.e2e_deleted_table";
const DELETED_TABLE_VS: &str = "UNITY_DELETED_TABLE_VS";
const DELETED_TABLE_CONN: &str = "UNITY_DELETED_TABLE_CREDS";

/// Scenario: The client surfaces a transport or HTTP-status failure as a clear, credential-safe error
#[test]
fn unity_pushdown_over_a_table_deleted_from_the_catalog_names_the_table() {
    setup();
    let mut conn = exa_conn();
    let table_name = "orphan_table";
    register_unity_table(&UnityTable {
        namespace: DELETED_TABLE_NAMESPACE,
        name: table_name,
        format: "PARQUET",
        location: "s3://warehouse/unity_parquet/e2e_deleted_table/orphan_table",
        columns: &[("id", json!("long"), "LONG")],
        partitions: &[],
        name_mapped: false,
    });
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(DELETED_TABLE_VS, DELETED_TABLE_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(DELETED_TABLE_CONN),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );

    let delete = reqwest::blocking::Client::new()
        .delete(format!(
            "{}/api/2.1/unity-catalog/tables/{DELETED_TABLE_NAMESPACE}.{table_name}",
            unity_catalog_url()
        ))
        .send()
        .unwrap_or_else(|e| panic!("DELETE {table_name}: {e}"));
    assert!(
        delete.status().is_success(),
        "DELETE {table_name} returned {}",
        delete.status()
    );

    assert_query_fails(
        &mut conn,
        &format!(
            "SELECT * FROM {DELETED_TABLE_VS}.{}",
            table_name.to_uppercase()
        ),
        &[&format!("{DELETED_TABLE_NAMESPACE}.{table_name}")],
    );

    conn.execute(&format!("DROP VIRTUAL SCHEMA {DELETED_TABLE_VS} CASCADE"));
}

/// Scenario: A declaration that disagrees with the Delta log fails the query
#[test]
fn unity_delta_query_fails_when_the_catalog_copy_disagrees_with_the_log() {
    setup();
    let mut conn = exa_conn();

    for (table, column, part) in [
        ("NO_MODE", "ID", "column-mapping mode is 'name'"),
        (
            "NO_PARTITION_INDEX",
            "NUMBER",
            r#"partitions by ["letter"]"#,
        ),
    ] {
        assert_query_fails(
            &mut conn,
            &format!("SELECT \"{column}\" FROM {}", copy_ref(table)),
            &[table, part, "type_json", "ALTER VIRTUAL SCHEMA ... REFRESH"],
        );
    }
}

/// Scenario: A declared non-nullable column that the Delta log marks nullable fails the query
#[test]
fn unity_delta_non_nullable_declaration_of_a_nullable_column_fails() {
    setup();
    let mut conn = exa_conn();
    let table = copy_ref("ID_NOT_NULL");

    for sql in [
        format!("SELECT ID FROM {table} WHERE ID IS NULL"),
        format!("SELECT NAME FROM {table}"),
    ] {
        assert_query_fails(
            &mut conn,
            &sql,
            &[
                "'ID'",
                "ID_NOT_NULL",
                "allows NULL",
                "ALTER VIRTUAL SCHEMA ... REFRESH",
            ],
        );
    }
}

/// Scenario: A non-nullable declared column is reported NOT NULL to Exasol
#[test]
fn unity_delta_non_nullable_column_is_declared_not_null() {
    setup();
    let mut conn = exa_conn();
    let nullability = column_nullability(&mut conn, COPY_VS_NAME, "ID_NOT_NULL");
    let of = |column: &str| {
        nullability
            .iter()
            .find(|(name, _)| name == column)
            .map(|(_, nullable)| nullable.as_str())
    };

    assert_eq!(
        (of("ID"), of("NAME")),
        (Some("FALSE"), Some("TRUE")),
        "{nullability:?}"
    );
}

/// Scenario: Every recorded Delta type change is validated, and an unsupported one refuses its column
/// Scenario: A table the reader cannot plan fails the query loud at plan time
#[test]
fn unity_unsupported_type_change_in_type_json_refuses_its_column() {
    setup();
    let mut conn = exa_conn();

    let notes = column_adapter_notes(&mut conn, VS_NAME, "TYPE_WIDENING");
    let refusal = note_of(&notes, "BYTE_DECIMAL")["refused"].to_string();
    for fragment in [
        "byte_decimal",
        "'byte'",
        "'decimal(4,1)'",
        "delta.typeChanges",
    ] {
        assert!(
            refusal.contains(fragment),
            "'{fragment}' missing: {refusal}"
        );
    }
    assert_eq!(note_of(&notes, "BYTE_LONG").get("refused"), None);
    assert_query_fails(
        &mut conn,
        &format!("SELECT BYTE_DECIMAL FROM {}", table_ref("TYPE_WIDENING")),
        &["byte_decimal", "'byte'", "'decimal(4,1)'"],
    );
}

/// Scenario: Delta pruning keeps every file with a matching row for every filter shape
#[test]
fn delta_pruning_fixture_files_hold_the_row_groups_pages_and_partition_values_the_cases_need() {
    setup();

    let log_uri = delta_first_commit_uri(PRUNING_DELTA_LOCATION);
    let log = get_fixture_object(&log_uri);
    let adds: Vec<Json> = std::str::from_utf8(&log)
        .unwrap_or_else(|e| panic!("{log_uri} is not UTF-8: {e}"))
        .lines()
        .map(|line| {
            serde_json::from_str::<Json>(line)
                .unwrap_or_else(|e| panic!("{log_uri} holds a line that is not JSON ({e}): {line}"))
        })
        .filter_map(|action| action.get("add").cloned())
        .collect();
    let uris: Vec<String> = adds
        .iter()
        .map(|add| {
            let path = add["path"]
                .as_str()
                .unwrap_or_else(|| panic!("an add action in {log_uri} has no path: {add}"));
            format!("{PRUNING_DELTA_LOCATION}/{path}")
        })
        .collect();

    assert_one_shaped_file_per_label("Delta", &uris);
    for (add, uri) in adds.iter().zip(&uris) {
        assert_add_describes_its_data_file(add, uri);
    }
}

/// Scenario: Every pruning path keeps every file with a matching row for every column type
#[test]
fn unity_parquet_pruning_fixture_files_hold_the_row_groups_and_pages_the_cases_need() {
    setup();
    let uris: Vec<String> = PRUNING_FILES
        .iter()
        .map(|file| hive_object_uri(PRUNING_PARQUET_BASE, file))
        .collect();
    assert_one_shaped_file_per_label("Unity Parquet", &uris);
}

/// The log's statistics come from the footer, so only its partition values and sizes can disagree
/// with the stored files.
fn assert_add_describes_its_data_file(add: &Json, uri: &str) {
    let cannot = format!(
        "the Delta log disagrees with its data file {uri}, so the fixture cannot prove Delta pruning"
    );
    let label = labels_named(uri)
        .pop_first()
        .unwrap_or_else(|| panic!("{uri} names no fixture label: {cannot}"));
    let file = PRUNING_FILES
        .iter()
        .find(|file| file.label == label)
        .unwrap_or_else(|| panic!("no fixture file is labelled {label}: {cannot}"));
    for (column, value) in [
        (PRUNING_PARTITION_COLUMN, file.partition),
        (PRUNING_TYPED_PARTITION_COLUMN, file.typed_partition),
    ] {
        assert_eq!(
            add["partitionValues"][column],
            json!(value),
            "partitionValues.{column}: {cannot}"
        );
    }
    assert_eq!(
        add["size"],
        json!(get_fixture_object(uri).len()),
        "size: {cannot}"
    );
}

/// The bounds and the summed null count of `column` over the row-group statistics.
fn footer_statistics(footer: &ParquetMetaData, column: &str) -> (Option<(Stat, Stat)>, u64) {
    let cannot = "the pruning fixture's Delta statistics cannot be derived";
    let index = footer
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|descriptor| descriptor.name() == column)
        .unwrap_or_else(|| panic!("the data file has no `{column}` column: {cannot}"));
    let mut values = Vec::new();
    let mut null_count = 0;
    for row_group in footer.row_groups() {
        let statistics = row_group
            .column(index)
            .statistics()
            .unwrap_or_else(|| panic!("a row group has no `{column}` statistics: {cannot}"));
        null_count += statistics
            .null_count_opt()
            .unwrap_or_else(|| panic!("a row group has no `{column}` null count: {cannot}"));
        let bounds = match statistics {
            Statistics::Int32(s) => s
                .min_opt()
                .zip(s.max_opt())
                .map(|(min, max)| [Stat::Int((*min).into()), Stat::Int((*max).into())]),
            Statistics::Int64(s) => s
                .min_opt()
                .zip(s.max_opt())
                .map(|(min, max)| [Stat::Int(*min), Stat::Int(*max)]),
            Statistics::Float(s) => s
                .min_opt()
                .zip(s.max_opt())
                .map(|(min, max)| [Stat::Float(*min), Stat::Float(*max)]),
            Statistics::Double(s) => s
                .min_opt()
                .zip(s.max_opt())
                .map(|(min, max)| [Stat::Double(*min), Stat::Double(*max)]),
            Statistics::ByteArray(s) => s.min_opt().zip(s.max_opt()).map(|(min, max)| {
                let text = |bytes: &parquet::data_type::ByteArray| {
                    Stat::Text(
                        bytes
                            .as_utf8()
                            .unwrap_or_else(|e| panic!("`{column}` is not UTF-8 ({e}): {cannot}"))
                            .to_string(),
                    )
                };
                [text(min), text(max)]
            }),
            other => panic!("`{column}` has unexpected statistics {other:?}: {cannot}"),
        };
        values.extend(bounds.into_iter().flatten());
    }
    (stat_bounds(values), null_count)
}

/// Scenario: Delta pruning keeps every file with a matching row for every filter shape
/// Scenario: A LIKE pattern prunes by its literal prefix
/// Scenario: A not-equal comparison prunes
/// Scenario: LIKE predicate translates with optional escape character
/// Scenario: Every pruning path keeps every file with a matching row for every column type
/// Scenario: A digits-only text literal converts for an integer column
#[test]
fn delta_pruning_keeps_every_file_with_a_matching_row() {
    setup();
    assert_cases_hold(Format::Delta);
}

/// Scenario: A partition value compares under its column's declared type
/// Scenario: A LIKE pattern prunes by its literal prefix
/// Scenario: A not-equal comparison prunes
/// Scenario: LIKE predicate translates with optional escape character
/// Scenario: Every pruning path keeps every file with a matching row for every column type
#[test]
fn unity_parquet_partition_pruning_keeps_every_file_with_a_matching_row() {
    setup();
    assert_cases_hold(Format::UnityParquet);
}

/// Scenario: A partition value compares under its column's declared type
/// Scenario: A comparison the declared type cannot decide exactly keeps the file
#[test]
fn unity_parquet_partitions_compare_under_every_declared_type() {
    setup();
    let mut conn = exa_conn();
    let table = format!("{VS_UNITY}.{}", TYPED_PARTITIONS_TABLE.to_uppercase());
    let every_file: &[&str] = &["t1", "t2", "t3", "t4"];
    let cases: [(&str, &[&str], &[i64]); 14] = [
        // A string comparison would keep `pi=10`, since "10" < "9".
        ("PI < 10", &["t1"], &[1, 2]),
        ("PDT = DATE '2024-03-02'", &["t2"], &[3, 4, 5]),
        ("PTS > TIMESTAMP '2024-03-01 06:00:00'", &["t2"], &[3, 4, 5]),
        ("PF = 0.5", &["t1"], &[1, 2]),
        ("PD > 1", &["t2"], &[3, 4, 5]),
        ("PB = FALSE", &["t2"], &[3, 4, 5]),
        ("PI IS NULL", &["t3"], &[6]),
        // 1.4 has no exact 32-bit float, and 9.5 no exact integer.
        ("PF > 1.4", every_file, &[3, 4, 5]),
        ("PI = 9.5", every_file, &[]),
        // A total float order would rank `-0.0` below `0` and prune `t4`.
        ("PD = 0", &["t4"], &[7]),
        ("PF = 0", &["t4"], &[7]),
        ("PD >= 0", &["t1", "t2", "t4"], &[1, 2, 3, 4, 5, 7]),
        ("PD IN (0, 3)", &["t4"], &[7]),
        ("PD BETWEEN 0 AND 0.05", &["t4"], &[7]),
    ];
    for (predicate, files, ids) in cases {
        let sql = format!("SELECT ID FROM {table} WHERE {predicate} ORDER BY ID");
        assert_eq!(sorted_ids(&mut conn, &sql), ids, "{predicate}: the rows");
        let plan = isolated_pushdown_statement(&mut conn, &sql);
        let scanned: Vec<&str> = TYPED_PARTITION_FILES
            .iter()
            .map(|(label, ..)| *label)
            .filter(|label| names_data_file(&plan, label))
            .collect();
        assert_eq!(scanned, files, "{predicate}: the scanned files in {plan}");
    }
}

/// Scenario: Aggregate without GROUP BY with all files pruned returns the native empty-set result
/// Scenario: A single-group request that does not decompose routes to the qualified wrapper
/// Scenario: Single-group HAVING is applied on every path
/// Scenario: A fully-pruned file list yields one shape-correct empty row for a scalar-over-aggregate select list
#[test]
fn delta_single_group_aggregates_match_the_oracle() {
    setup();
    assert_single_group_aggregates_match_oracle(Format::Delta);
}

/// Scenario: A nested aggregate over an expression declines the split
/// Scenario: A group key travels with its exact type
/// Scenario: An unprojected bare-column group key takes its column type
/// Scenario: An all-pruned grouped request types a text scalar over an aggregate
#[test]
fn delta_grouped_aggregates_match_the_oracle() {
    setup();
    assert_grouped_aggregates_match_oracle(Format::Delta);
}

const VS_PROXY: &str = "UNITY_PROXY_VS";

/// Creates, once, the Unity virtual schema whose catalog and storage requests only the forward
/// proxy resolves.
fn create_proxy_virtual_schema() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        setup();
        let proxy_url = stack::proxy_url_internal();
        let proxy = [("HTTP_PROXY", proxy_url.as_str())];
        let mut conn = exa_conn();
        create_proxied_schema_and_scripts(
            &mut conn,
            stack::PROXY_ADAPTER_SCHEMA,
            &proxy,
            &proxy,
            &[stack::UNITY_CATALOG_VIA_PROXY, stack::SEAWEEDFS_VIA_PROXY],
        );
        create_virtual_schema_with_password(
            &mut conn,
            &VsProps::new(VS_PROXY, UNITY_NAMESPACE)
                .proxied("UNITY_PROXY_CREDS")
                .with_catalog_kind("UNITY_CATALOG"),
            stack::UNITY_CATALOG_VIA_PROXY,
            &local_stack_connection_password().via_proxy(),
        );
    });
}

/// Scenario: Catalog, storage, and STS requests go through the proxy
#[test]
fn unity_catalog_and_delta_log_reads_go_through_the_proxy() {
    create_proxy_virtual_schema();
    assert_eq!(
        exa_conn().query_scalar_i64(&format!("SELECT COUNT(*) FROM {VS_PROXY}.TABLE_WITH_DV")),
        8
    );
}

/// Scenario: Every reference to one table in a statement loads the table once and prunes it with its own filter
#[test]
fn unity_delta_references_load_the_table_once_and_prune_their_own_files() {
    create_proxy_virtual_schema();
    let mut conn = exa_conn();
    let table = format!("{VS_PROXY}.MULTI_PART_STATS");
    let branches = [
        format!("SELECT ID FROM {table} WHERE ID <= 2"),
        format!("SELECT ID FROM {table} WHERE ID >= 4"),
    ];
    let union = branches.join(" UNION ALL ");
    let self_join = format!(
        "SELECT a.ID FROM {table} a JOIN {table} b ON a.ID = b.ID WHERE a.ID <= 4 AND b.ID >= 2"
    );

    let alone: Vec<String> = branches
        .iter()
        .map(|branch| isolated_pushdown_statement(&mut conn, branch))
        .collect();
    assert_eq!(
        pushdown_statements(&mut conn, &union),
        alone,
        "each UNION ALL branch pushes the SQL it pushes as a statement of its own"
    );

    for (shape, sql, expected_ids, join) in [
        ("UNION ALL", &union, vec![1, 2, 4, 5], false),
        ("self-join", &self_join, vec![2, 3, 4], true),
    ] {
        let sql = format!("SELECT ID FROM ({sql}) ORDER BY ID");
        if join {
            // A fallback to one pushdown per occurrence would also load the table once.
            let pushed = pushdown_statements(&mut conn, &sql);
            assert!(
                pushed.len() == 1 && has_broadcast_join_block(&pushed[0]),
                "{shape}: one broadcast pushdown: {pushed:?}"
            );
        }
        let mut ids = Vec::new();
        let [table_gets, log_lists] = stack::count_proxy_requests(
            [
                format!(
                    "GET {}/api/2.1/unity-catalog/tables/unity.delta_e2e.multi_part_stats ",
                    stack::UNITY_CATALOG_VIA_PROXY
                )
                .as_str(),
                format!(
                    "GET {}/warehouse?list-type=2&prefix=delta%2Fmulti-part-stats%2F_delta_log%2F",
                    stack::SEAWEEDFS_VIA_PROXY
                )
                .as_str(),
            ],
            || ids = int_column(&conn.query_columns(&sql)[0]),
        );

        assert_eq!(ids, expected_ids, "{shape}: the IDs both filters keep");
        assert_eq!(table_gets, 1, "{shape}: one Unity table GET");
        assert_eq!(log_lists, 1, "{shape}: one _delta_log LIST");
    }
}

/// Scenario: A Unity Catalog table answers from its table properties
#[test]
fn unity_join_logs_ndv_from_table_properties() {
    const NAMESPACE: &str = "unity.join_stats";
    const ADAPTER_SCHEMA: &str = "UNITY_STATS_ADAPTER";
    const VS: &str = "UNITY_STATS_VS";
    const MARKER: &str = "LHJOINSTATS";
    setup();
    let columns = [("id", json!("long"), "LONG"), ("k", json!("long"), "LONG")];
    let batch = RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as _),
        ("k", Arc::new(Int64Array::from(vec![1, 1, 2])) as _),
    ])
    .expect("join_stats batch");
    let delta = UnityTable {
        namespace: NAMESPACE,
        name: "stats_delta",
        format: "DELTA",
        location: "s3://warehouse/unity_join_stats/stats_delta",
        columns: &columns,
        partitions: &[],
        name_mapped: false,
    };
    write_delta_table(
        &delta,
        &[DeltaDataFile {
            path: "part-00000.parquet".to_string(),
            partition_values: json!({}),
            parquet: encode_parquet(&batch),
            stats: json!({"numRecords": 3}),
        }],
    );
    // Counts as Spark states them: no check against the rows, and an unusable value is no count.
    register_unity_table_with_properties(
        &delta,
        &[
            ("spark.sql.statistics.colStats.k.distinctCount", "7"),
            ("spark.sql.statistics.colStats.id.distinctCount", "many"),
        ],
    );
    let parquet_location = "s3://warehouse/unity_join_stats/stats_parquet";
    write_parquet_fixture(&format!("{parquet_location}/p1.parquet"), batch);
    register_unity_table_with_properties(
        &UnityTable {
            name: "stats_parquet",
            format: "PARQUET",
            location: parquet_location,
            ..delta
        },
        &[("spark.sql.statistics.colStats.k.distinctCount", "3")],
    );

    let mut conn = exa_conn();
    create_debug_adapter_schema(&mut conn, ADAPTER_SCHEMA);
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(VS, NAMESPACE)
            .with_adapter_schema(ADAPTER_SCHEMA)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name("UNITY_STATS_CREDS"),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );

    let output = ScriptOutput::since_now();
    let mut session = exa_conn();
    output.attach(&mut session);
    explain_virtual_sql(
        &mut session,
        &format!(
            "SELECT d.ID FROM {VS}.STATS_DELTA d JOIN {VS}.STATS_PARQUET p ON d.K = p.K \
             WHERE d.ID > 0"
        ),
    );
    let lines: Vec<String> = output
        .wait_for_lines(MARKER, 2)
        .iter()
        .map(|line| line[line.find(MARKER).expect("a marked line")..].to_string())
        .collect();
    assert_eq!(
        lines,
        [
            format!("{MARKER} relation=LHS_T0 table=STATS_DELTA ID=unknown K=7"),
            format!("{MARKER} relation=LHS_T1 table=STATS_PARQUET K=3"),
        ]
    );
    conn.execute(&format!("DROP VIRTUAL SCHEMA {VS} CASCADE"));
}

const COMMENTS_NAMESPACE: &str = "unity.e2e_comments";
const COMMENTS_VS: &str = "UNITY_COMMENTS_VS";

/// Registers `name` with a table comment and a comment on `id` only. The create path reads
/// neither the Delta log nor a data file, so the location holds nothing.
fn register_commented_table(name: &str, format: &str) {
    let (catalog_name, schema_name) = split_unity_namespace(COMMENTS_NAMESPACE);
    let column = |position: usize, column: &str, comment: Option<&str>| {
        let mut entry = json!({
            "name": column, "type_text": "bigint", "type_name": "LONG",
            "type_json": json!({"name": column, "type": "long", "nullable": true, "metadata": {}})
                .to_string(),
            "position": position, "nullable": true
        });
        if let Some(comment) = comment {
            entry["comment"] = json!(comment);
        }
        entry
    };
    replace_unity_table(
        COMMENTS_NAMESPACE,
        name,
        json!({
            "name": name, "catalog_name": catalog_name, "schema_name": schema_name,
            "table_type": "EXTERNAL", "data_source_format": format,
            "storage_location": format!("s3://warehouse/unity_comments/{name}"),
            "comment": format!("{format} table comment"),
            "columns": [column(0, "id", Some("Row id")), column(1, "plain", None)]
        }),
    );
}

/// Scenario: A Unity Catalog table reports its comment and its columns' comments
#[test]
fn unity_tables_report_comments() {
    setup();
    register_commented_table("commented_delta", "DELTA");
    register_commented_table("commented_parquet", "PARQUET");
    let mut conn = exa_conn();
    create_virtual_schema_with_password(
        &mut conn,
        &VsProps::new(COMMENTS_VS, COMMENTS_NAMESPACE)
            .with_catalog_kind("UNITY_CATALOG")
            .with_catalog_conn_name(CONN_NAME),
        UNITY_CATALOG_URI_INTERNAL,
        &local_stack_connection_password(),
    );
    for (table, format) in [
        ("COMMENTED_DELTA", "DELTA"),
        ("COMMENTED_PARQUET", "PARQUET"),
    ] {
        assert_eq!(
            table_comment(&mut conn, COMMENTS_VS, table),
            format!("{format} table comment"),
            "{format} table: the comment comes from Unity Catalog's table comment"
        );
        assert_eq!(
            column_comment(&mut conn, COMMENTS_VS, table, "ID"),
            "Row id"
        );
        assert_eq!(
            column_comment(&mut conn, COMMENTS_VS, table, "PLAIN"),
            serde_json::Value::Null
        );
    }
}
