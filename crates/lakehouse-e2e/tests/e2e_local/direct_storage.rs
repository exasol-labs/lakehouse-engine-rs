//! `CATALOG_KIND = 'DIRECT_STORAGE'`: a plain directory of Parquet files on SeaweedFS,
//! queried with no catalog service. FAILS (never skips) when the stack is unreachable.

use crate::common::e2e_harness::{
    BROADCAST_JOIN, Expect, NATIVE_COPY, PathCheck, SCAN_SCRIPT_NAME, VARCHAR_JSON, VsProps,
    assert_binary_columns_match_native_copy, assert_decimal_orders_numerically,
    assert_filters_match_native_copy, assert_hex_literal_compares_bytes, assert_notes_well_formed,
    assert_query_fails, assert_refused_column, assert_text_columns, assert_type_matrix,
    case_failures, column_adapter_notes, create_native_copy, create_virtual_schema_with_password,
    declared_type, error_text, exa_conn, explain_virtual_sql, has_broadcast_join_block,
    identifier_note, isolated_pushdown_statement, map_cases, native_copy_mismatch, note_of,
    nullable_text, parse_int, parse_numeric, partition_positions, reads, refuses, skip_reason,
    skipped_entries, text_column, try_create_virtual_schema_with_password, value_to_string,
};
use crate::common::exasol_ws::ExaConn;
use crate::common::raw_parquet::{
    delete_fixture_object, delete_fixture_prefix, encode_parquet_message, encode_parquet_with,
    get_fixture_object, put_fixture_object, write_parquet_column, write_parquet_fixture,
};
use crate::common::seed::{
    ALL_TYPES_DATE_DAYS, ALL_TYPES_IDS, ALL_TYPES_IDS_TEXT, ALL_TYPES_TIME_MICROS,
    BINARY_VALUES_TEXT, DECIMAL_10_2_VALUES_TEXT, DECIMAL_18_0_VALUES_TEXT,
    DECIMAL_36_6_VALUES_TEXT, DECIMAL_38_10_VALUES_TEXT, FIXED_16_VALUES_TEXT, FLOAT32_VALUES_TEXT,
    INT8_VALUES_TEXT, INT16_VALUES_TEXT, INT32_VALUES_TEXT, STRUCT_BINARY_VALUES_TEXT,
    TEXT_VALUES_TEXT, TIME64_VALUES_TEXT, all_types_ids, binary_values, decimal_18_0_values,
    decimal_36_6_values, decimal_38_10_values, fixed_16_values, float32_values, int8_values,
    int16_values, int32_values, struct_binary_values, text_values, time64_values,
};
use crate::common::stack::CatalogConnectionPassword;
use crate::common::timestamp_precision::engine_honors_declared_precision;
use crate::fixtures::{direct_storage_password, stack, vs_table};

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    DurationMicrosecondArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, IntervalDayTimeArray, ListBuilder, MapArray, StringArray, StringBuilder,
    StructArray, Time32MillisecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Fields, IntervalDayTime, Schema, TimeUnit, i256};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::data_type::{
    ByteArray, ByteArrayType, FixedLenByteArray, FixedLenByteArrayType, Int64Type, Int96, Int96Type,
};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::Value as Json;

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

const BASE_DIRECT: &str = "s3://warehouse/direct/";
const BASE_INCOMPATIBLE: &str = "s3://warehouse/direct_incompatible/";
const BASE_DISCOVERY: &str = "s3://warehouse/direct_discovery/";
const BASE_COLLISION_MISSING: &str = "s3://warehouse/direct_hive_collision_missing/";
const BASE_REFRESH: &str = "s3://warehouse/direct_refresh/";
/// Its own base path: its name collision fails every full REFRESH of the base path it uses.
const BASE_REFRESH_NAMES: &str = "s3://warehouse/direct_refresh_names/";
const BASE_TABLE_FILTER: &str = "s3://warehouse/direct_table_filter/";
const BASE_AWKWARD: &str = "s3://warehouse/direct_awkward_names/";
/// Only SeaweedFS's `anonymous` identity (`seaweedfs-iam.json`) makes this bucket readable unsigned.
const BASE_PUBLIC: &str = "s3://public/direct_public/";

const VS_DIRECT: &str = "DIRECT_LAKEHOUSE";
const VS_DIRECT_NARROW: &str = "DIRECT_LAKEHOUSE_NARROW";
const VS_HIVE_OFF: &str = "DIRECT_HIVE_OFF";
const VS_INCOMPATIBLE: &str = "DIRECT_INCOMPATIBLE_VS";
const VS_DISCOVERY: &str = "DIRECT_DISCOVERY_VS";
const VS_DISCOVERY_NS: &str = "DIRECT_DISCOVERY_NS_VS";
const VS_DISCOVERY_EMPTY_NS: &str = "DIRECT_DISCOVERY_EMPTY_NS_VS";
const VS_COLLISION_MISSING: &str = "DIRECT_HIVE_COLLISION_MISSING";
const VS_COLLISION_MISSING_HIVE_OFF: &str = "DIRECT_HIVE_COLLISION_MISSING_OFF";
const VS_REFRESH: &str = "DIRECT_REFRESH_VS";
const VS_REFRESH_NAMES: &str = "DIRECT_REFRESH_NAMES_VS";
const VS_TABLE_FILTER: &str = "DIRECT_TABLE_FILTER_VS";
const VS_AWKWARD: &str = "DIRECT_AWKWARD_NAMES_VS";
const VS_PUBLIC: &str = "DIRECT_PUBLIC_VS";

const CONN_DIRECT: &str = "DIRECT_STORAGE_CREDS";
const CONN_INCOMPATIBLE: &str = "DIRECT_STORAGE_INCOMPATIBLE_CREDS";
const CONN_DISCOVERY: &str = "DIRECT_STORAGE_DISCOVERY_CREDS";
const CONN_COLLISION_MISSING: &str = "DIRECT_STORAGE_COLLISION_MISSING_CREDS";
const CONN_REFRESH: &str = "DIRECT_STORAGE_REFRESH_CREDS";
const CONN_REFRESH_NAMES: &str = "DIRECT_STORAGE_REFRESH_NAMES_CREDS";
const CONN_TABLE_FILTER: &str = "DIRECT_STORAGE_TABLE_FILTER_CREDS";
const CONN_AWKWARD: &str = "DIRECT_STORAGE_AWKWARD_NAMES_CREDS";
const CONN_PUBLIC: &str = "DIRECT_STORAGE_PUBLIC_CREDS";

fn direct_vs<'a>(vs_name: &'a str, conn_name: &'a str) -> VsProps<'a> {
    VsProps::new(vs_name, "")
        .with_catalog_kind("DIRECT_STORAGE")
        .with_catalog_conn_name(conn_name)
}

fn create_direct_vs(conn: &mut ExaConn, vs_name: &str, conn_name: &str, base: &str) {
    create_virtual_schema_with_password(
        conn,
        &direct_vs(vs_name, conn_name),
        base,
        &direct_storage_password(),
    );
}

fn try_create_direct_vs(conn: &mut ExaConn, vs_name: &str, conn_name: &str, base: &str) -> Json {
    try_create_virtual_schema_with_password(
        conn,
        &direct_vs(vs_name, conn_name),
        base,
        &direct_storage_password(),
    )
}

fn assert_mentions(msg: &str, needles: &[&str]) {
    for needle in needles {
        assert!(msg.contains(needle), "error must mention {needle:?}: {msg}");
    }
}

static SETUP_DONE: OnceLock<()> = OnceLock::new();

fn setup() {
    SETUP_DONE.get_or_init(|| {
        stack();
        write_all_fixtures();

        let mut conn = exa_conn();

        create_virtual_schema_with_password(
            &mut conn,
            // One shard per `stats` file, so a group's value and its NULL-only file stay apart.
            &VsProps::new(VS_DIRECT, "")
                .with_catalog_kind("DIRECT_STORAGE")
                .with_parallelism_factor(STATS_FILES as usize),
            BASE_DIRECT,
            &direct_storage_password(),
        );
        create_virtual_schema_with_password(
            &mut conn,
            &direct_vs(VS_DIRECT_NARROW, CONN_DIRECT).with_merge_schema("FALSE"),
            BASE_DIRECT,
            &direct_storage_password(),
        );
        create_virtual_schema_with_password(
            &mut conn,
            &direct_vs(VS_HIVE_OFF, CONN_DIRECT).with_hive_partitioning("FALSE"),
            BASE_DIRECT,
            &direct_storage_password(),
        );

        create_direct_vs(&mut conn, VS_DISCOVERY, CONN_DISCOVERY, BASE_DISCOVERY);
        create_virtual_schema_with_password(
            &mut conn,
            &VsProps::new(VS_DISCOVERY_NS, "sub")
                .with_catalog_kind("DIRECT_STORAGE")
                .with_catalog_conn_name(CONN_DISCOVERY),
            BASE_DISCOVERY,
            &direct_storage_password(),
        );
        create_virtual_schema_with_password(
            &mut conn,
            &VsProps::new(VS_DISCOVERY_EMPTY_NS, "nonexistent_ns")
                .with_catalog_kind("DIRECT_STORAGE")
                .with_catalog_conn_name(CONN_DISCOVERY),
            BASE_DISCOVERY,
            &direct_storage_password(),
        );
    });
}

fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("EVENT_ID", DataType::Int64, false),
        Field::new("NAME", DataType::Utf8, true),
        Field::new("EVENT_DATE", DataType::Date32, true),
        Field::new(
            "EVENT_TS",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("AMOUNT", DataType::Decimal128(10, 2), true),
        Field::new("IS_ACTIVE", DataType::Boolean, true),
        Field::new("SCORE", DataType::Float64, true),
    ]))
}

/// Indexed by `EVENT_ID - 1`.
const EVENT_NAMES: [&str; 5] = ["alice", "bob", "carol", "dave", "erin"];
const EVENT_ACTIVE: [bool; 5] = [true, false, true, false, true];
const EVENT_SCORES: [f64; 5] = [1.1, 2.2, 3.3, 4.4, 5.5];

fn events_batch(ids: &[i64]) -> RecordBatch {
    let idx = |id: i64| (id - 1) as usize;
    let names: Vec<&str> = ids.iter().map(|&id| EVENT_NAMES[idx(id)]).collect();
    let active: Vec<bool> = ids.iter().map(|&id| EVENT_ACTIVE[idx(id)]).collect();
    let scores: Vec<f64> = ids.iter().map(|&id| EVENT_SCORES[idx(id)]).collect();
    let dates: Vec<i32> = ids.iter().map(|&id| 19000 + id as i32).collect();
    let ts: Vec<i64> = ids
        .iter()
        .map(|&id| 1_700_000_000_000_000 + id * 1_000_000)
        .collect();
    let amounts: Vec<i128> = ids.iter().map(|&id| (id * 1050) as i128).collect();

    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names)),
            Arc::new(Date32Array::from(dates)),
            Arc::new(TimestampMicrosecondArray::from(ts)),
            Arc::new(
                Decimal128Array::from(amounts)
                    .with_precision_and_scale(10, 2)
                    .expect("events AMOUNT precision/scale is valid"),
            ),
            Arc::new(BooleanArray::from(active)),
            Arc::new(Float64Array::from(scores)),
        ],
    )
    .expect("events batch construction is infallible")
}

fn nested_batch(id: i64, value: &str) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("VALUE", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringArray::from(vec![value])),
        ],
    )
    .expect("nested batch construction is infallible")
}

fn widened_narrow_file() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("QTY", DataType::Int32, true),
        Field::new("PRICE", DataType::Float32, true),
        Field::new("STAMP", DataType::Date32, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 2])),
            Arc::new(Int32Array::from(vec![10, 20])),
            Arc::new(Float32Array::from(vec![1.5f32, 2.5])),
            Arc::new(Date32Array::from(vec![-1, 19_737])),
        ],
    )
    .expect("widened narrow-file batch construction is infallible")
}

/// `QTY = 5_000_000_000` exceeds `i32`, so it errors only under the narrow
/// `MERGE_SCHEMA = 'FALSE'` declaration.
fn widened_wide_file() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("QTY", DataType::Int64, true),
        Field::new("PRICE", DataType::Float64, true),
        Field::new(
            "STAMP",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![3i64, 4])),
            Arc::new(Int64Array::from(vec![5_000_000_000i64, 40])),
            Arc::new(Float64Array::from(vec![3.5f64, 4.5])),
            Arc::new(TimestampNanosecondArray::from(vec![
                1_000_000_000i64,
                60_000_000_000,
            ])),
        ],
    )
    .expect("widened wide-file batch construction is infallible")
}

fn missing_col_file1() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("A", DataType::Int64, true),
        Field::new("B", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 2])),
            Arc::new(StringArray::from(vec!["x", "y"])),
        ],
    )
    .expect("missing_col file1 batch construction is infallible")
}

fn missing_col_file2() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("A", DataType::Int64, true)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![3i64]))])
        .expect("missing_col file2 batch construction is infallible")
}

const MANY_FILES: i64 = 20;

fn own_column_file(file: i64) -> RecordBatch {
    id_row(
        file,
        [(
            Field::new(format!("C{file:02}"), DataType::Int64, true),
            Arc::new(Int64Array::from(vec![file * 10])) as ArrayRef,
        )],
    )
}

fn footer_past_the_read_hint() -> WriterProperties {
    WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "padding".to_string(),
            "x".repeat(100_000),
        )]))
        .build()
}

fn incompatible_file1() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("X", DataType::Utf8, true)]));
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["hello"]))])
        .expect("incompatible file1 batch construction is infallible")
}

fn incompatible_file2() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("X", DataType::Int64, true)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![42i64]))])
        .expect("incompatible file2 batch construction is infallible")
}

fn event_labels_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("EVENT_ID", DataType::Int64, false),
        Field::new("LABEL", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 3, 5])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .expect("event_labels batch construction is infallible")
}

fn id_row<const N: usize>(id: i64, extra: [(Field, ArrayRef); N]) -> RecordBatch {
    let (fields, columns): (Vec<Field>, Vec<ArrayRef>) = std::iter::once((
        Field::new("ID", DataType::Int64, false),
        Arc::new(Int64Array::from(vec![id])) as ArrayRef,
    ))
    .chain(extra)
    .unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .expect("one-row fixture batch construction is infallible")
}

fn discovery_id_batch(id: i64) -> RecordBatch {
    id_row(id, [])
}

fn tags_column() -> ArrayRef {
    let mut builder = ListBuilder::new(StringBuilder::new());
    builder.values().append_option(Some("x"));
    builder.values().append_option(Some("y"));
    builder.append(true);
    builder.append_null();
    Arc::new(builder.finish())
}

fn address_column() -> ArrayRef {
    let street: ArrayRef = Arc::new(StringArray::from(vec![Some("Main St"), None]));
    let city: ArrayRef = Arc::new(StringArray::from(vec![Some("Town"), None]));
    Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("STREET", DataType::Utf8, true),
                Field::new("CITY", DataType::Utf8, true),
            ]),
            vec![street, city],
            Some(NullBuffer::from(vec![true, false])),
        )
        .expect("ADDRESS struct column construction is infallible"),
    )
}

fn attrs_column() -> ArrayRef {
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let values: ArrayRef = Arc::new(StringArray::from(vec!["1", "2"]));
    let entries = StructArray::try_new(
        Fields::from(vec![
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Utf8, true),
        ]),
        vec![keys, values],
        None,
    )
    .expect("ATTRS entries struct construction is infallible");
    let entries_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    Arc::new(
        MapArray::try_new(
            entries_field,
            OffsetBuffer::new(vec![0i32, 2, 2].into()),
            entries,
            Some(NullBuffer::from(vec![true, false])),
            false,
        )
        .expect("ATTRS map column construction is infallible"),
    )
}

fn complex_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new(
            "TAGS",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        Field::new(
            "ADDRESS",
            DataType::Struct(Fields::from(vec![
                Field::new("STREET", DataType::Utf8, true),
                Field::new("CITY", DataType::Utf8, true),
            ])),
            true,
        ),
        Field::new(
            "ATTRS",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("keys", DataType::Utf8, false),
                        Field::new("values", DataType::Utf8, true),
                    ])),
                    false,
                )),
                false,
            ),
            true,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 2])),
            tags_column(),
            address_column(),
            attrs_column(),
        ],
    )
    .expect("complex batch construction is infallible")
}

/// The Arrow types `events` and `complex` do not carry.
fn all_types_batch() -> RecordBatch {
    let time_of_day_millis = (ALL_TYPES_TIME_MICROS / 1_000_000 * 1_000) as i32;
    let decimal256 = Decimal256Array::from(vec![
        Some(i256::from_i128(1234)),
        Some(i256::from_i128(-5)),
        None,
    ])
    .with_precision_and_scale(50, 2)
    .expect("Decimal256(50,2)");
    RecordBatch::try_from_iter_with_nullable(vec![
        ("id", all_types_ids(), false),
        ("c_int8", int8_values(), true),
        ("c_int16", int16_values(), true),
        ("c_int32", int32_values(), true),
        (
            "c_uint8",
            Arc::new(UInt8Array::from(vec![Some(255), Some(0), None])) as ArrayRef,
            true,
        ),
        (
            "c_uint16",
            Arc::new(UInt16Array::from(vec![Some(65_535), Some(0), None])),
            true,
        ),
        (
            "c_uint32",
            Arc::new(UInt32Array::from(vec![Some(u32::MAX), Some(0), None])),
            true,
        ),
        (
            "c_uint64",
            Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(0), None])),
            true,
        ),
        ("c_float32", float32_values(), true),
        (
            "c_largeutf8",
            cast(&text_values(), &DataType::LargeUtf8).expect("LargeUtf8"),
            true,
        ),
        ("c_decimal128_18_0", decimal_18_0_values(), true),
        ("c_decimal128_36_6", decimal_36_6_values(), true),
        ("c_decimal128_38_10", decimal_38_10_values(), true),
        ("c_decimal256_50_2", Arc::new(decimal256), true),
        (
            "c_time32",
            Arc::new(Time32MillisecondArray::from(vec![
                Some(time_of_day_millis),
                Some(0),
                None,
            ])),
            true,
        ),
        ("c_time64", time64_values(), true),
        (
            "c_duration",
            Arc::new(DurationMicrosecondArray::from(vec![
                Some(1_500_000),
                Some(0),
                None,
            ])),
            true,
        ),
        (
            "c_interval",
            Arc::new(IntervalDayTimeArray::from(vec![
                Some(IntervalDayTime::new(1, 2000)),
                Some(IntervalDayTime::new(0, 0)),
                None,
            ])),
            true,
        ),
        ("c_binary", binary_values(&DataType::Binary), true),
        ("c_largebinary", binary_values(&DataType::LargeBinary), true),
        ("c_fixedsizebinary", fixed_16_values(), true),
        ("c_struct_binary", struct_binary_values(None), true),
        (
            "c_ts_ms",
            timestamp_unit_values(TimeUnit::Millisecond, None),
            true,
        ),
        (
            "c_ts_us",
            timestamp_unit_values(TimeUnit::Microsecond, None),
            true,
        ),
        (
            "c_ts_ns",
            timestamp_unit_values(TimeUnit::Nanosecond, None),
            true,
        ),
        (
            "c_tstz_ms",
            timestamp_unit_values(TimeUnit::Millisecond, Some("UTC")),
            true,
        ),
        (
            "c_tstz_us",
            timestamp_unit_values(TimeUnit::Microsecond, Some("UTC")),
            true,
        ),
        (
            "c_tstz_ns",
            timestamp_unit_values(TimeUnit::Nanosecond, Some("UTC")),
            true,
        ),
    ])
    .expect("all_types batch")
}

/// 2025-06-01 00:00:00.123456789 UTC: every unit's own digits differ from the coarser units'.
const TIMESTAMP_UNITS_NANOS: i64 = 1_748_736_000_123_456_789;

/// `TIMESTAMP_UNITS_NANOS` truncated to `unit`, the epoch, and NULL.
fn timestamp_unit_values(unit: TimeUnit, tz: Option<&str>) -> ArrayRef {
    let divisor = match unit {
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        _ => 1,
    };
    let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
        Some(TIMESTAMP_UNITS_NANOS / divisor * divisor),
        Some(0),
        None,
    ]));
    cast(&nanos, &DataType::Timestamp(unit, tz.map(Into::into))).expect("timestamp unit cast")
}

/// Types only a Parquet logical-type annotation, or its absence, can declare, written with
/// no embedded Arrow schema so the reader sees the annotation alone.
fn annotated_types_bytes() -> Bytes {
    encode_parquet_message(
        "message annotated_types {
            REQUIRED INT64 id;
            OPTIONAL BYTE_ARRAY c_enum (ENUM);
            OPTIONAL BYTE_ARRAY c_bson (BSON);
            OPTIONAL FIXED_LEN_BYTE_ARRAY (16) c_uuid (UUID);
            OPTIONAL INT96 c_int96;
            OPTIONAL BYTE_ARRAY c_byte_array;
            OPTIONAL GROUP c_struct_enum {
                OPTIONAL BYTE_ARRAY k (ENUM);
            }
        }",
        |row_group| {
            let present = Some([1, 1, 0].as_slice());
            write_parquet_column::<_, Int64Type>(row_group, &ALL_TYPES_IDS, None);
            write_parquet_column::<_, ByteArrayType>(
                row_group,
                &[ByteArray::from("red"), ByteArray::from("green")],
                present,
            );
            write_parquet_column::<_, ByteArrayType>(
                row_group,
                &[
                    ByteArray::from(vec![5, 0, 0, 0, 0]),
                    ByteArray::from(vec![5, 0, 0, 0, 0]),
                ],
                present,
            );
            write_parquet_column::<_, FixedLenByteArrayType>(
                row_group,
                &[
                    FixedLenByteArray::from(vec![0x55; 16]),
                    FixedLenByteArray::from(vec![0x11; 16]),
                ],
                present,
            );
            let julian_unix_epoch: u32 = 2_440_588;
            let nanos_of_day: u64 = (10 * 3600 + 30 * 60 + 45) * 1_000_000_000;
            let mut timestamp = Int96::new();
            timestamp.set_data(
                nanos_of_day as u32,
                (nanos_of_day >> 32) as u32,
                julian_unix_epoch + ALL_TYPES_DATE_DAYS as u32,
            );
            let mut epoch = Int96::new();
            epoch.set_data(0, 0, julian_unix_epoch);
            write_parquet_column::<_, Int96Type>(row_group, &[timestamp, epoch], present);
            write_parquet_column::<_, ByteArrayType>(
                row_group,
                &[ByteArray::from("legacy-a"), ByteArray::from("legacy-b")],
                present,
            );
            write_parquet_column::<_, ByteArrayType>(
                row_group,
                &[ByteArray::from("blue"), ByteArray::from("amber")],
                Some(&[2, 2, 0]),
            );
        },
    )
}

fn sales_batch(ids: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("AMOUNT", DataType::Float64, true),
    ]));
    let amounts: Vec<f64> = ids.iter().map(|&id| id as f64 * 10.5).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Float64Array::from(amounts)),
        ],
    )
    .expect("sales batch construction is infallible")
}

fn discounted_sales_batch(ids: &[i64]) -> RecordBatch {
    let sales = sales_batch(ids);
    let mut fields = sales.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("DISCOUNT", DataType::Float64, true)));
    let mut columns = sales.columns().to_vec();
    let discounts: Vec<f64> = ids.iter().map(|&id| id as f64 / 10.0).collect();
    columns.push(Arc::new(Float64Array::from(discounts)));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .expect("discounted sales batch construction is infallible")
}

/// Byte order ranks these `B < a < é`, unlike a case-insensitive or locale order,
/// so a range predicate tells the orders apart.
const REGION_VALUES: [&str; 3] = ["B", "a", "é"];

/// `SECOND(TS, 3)` is 5.25, so `SECOND(TS, 3) > 1` holds on every row.
const REGION_TS_MICROS: i64 = 1_767_225_605_250_000;

fn regions_batch(id: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("TS", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(TimestampMicrosecondArray::from(vec![REGION_TS_MICROS])),
        ],
    )
    .expect("regions batch construction is infallible")
}

fn stored_k_batch(id: i64, stored_k: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("K", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![stored_k])),
        ],
    )
    .expect("stored-K batch construction is infallible")
}

const DATE_RANGE_DAYS: [i32; 6] = [
    19_723,
    -719_162,
    2_932_896,
    100_000_000,
    2_932_897,
    -719_163,
];

/// Rows 2 and 3 pair each placeholder DATE with the other placeholder TIMESTAMP.
const DATE_RANGE_TS_MICROS: [Option<i64>; 6] = [
    Some(1_704_110_400_000_000),
    Some(253_402_300_799_999_999),
    Some(-62_135_596_800_000_000),
    None,
    None,
    None,
];

fn date_range_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("STORED_DATE", DataType::Date32, true),
        Field::new(
            "STORED_TS",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 2, 3, 4, 5, 6])),
            Arc::new(Date32Array::from(DATE_RANGE_DAYS.to_vec())),
            Arc::new(TimestampMicrosecondArray::from(
                DATE_RANGE_TS_MICROS.to_vec(),
            )),
        ],
    )
    .expect("date_range batch construction is infallible")
}

/// `DCM` in cents: fractions next to both integers, both signs, and the precision's bounds.
const DECIMAL_ROUNDING_CENTS: [Option<i128>; 8] = [
    Some(101),
    Some(199),
    Some(-101),
    Some(-199),
    Some(0),
    Some(999_999_999),
    Some(-999_999_999),
    None,
];

/// `X` values are exact in binary, so no DOUBLE rounding difference reaches a comparison.
const DECIMAL_ROUNDING_DOUBLES: [Option<f64>; 8] = [
    Some(2.5),
    Some(-125.75),
    Some(0.375),
    Some(-2.5),
    Some(0.0),
    Some(1234.5),
    Some(7.25),
    None,
];

/// Digit counts on both sides of zero, one beyond `DCM`'s scale, and a NULL beside values.
const DECIMAL_ROUNDING_PLACES: [Option<i128>; 8] = [
    Some(1),
    Some(-1),
    Some(2),
    Some(0),
    Some(3),
    Some(-2),
    None,
    Some(1),
];

/// The first two differ by 1 above 2^53, where a DOUBLE cannot tell them apart.
const ROUNDING_BIGINTS: [Option<i64>; 8] = [
    Some(1_796_502_611_123_456_789),
    Some(1_796_502_611_123_456_790),
    Some(-1_796_502_611_123_456_789),
    Some(i64::MAX),
    Some(i64::MIN),
    Some(0),
    Some(15),
    None,
];

/// The first two leave INT when rounded to tens.
const ROUNDING_INTS: [Option<i32>; 8] = [
    Some(i32::MAX),
    Some(i32::MIN),
    Some(15),
    Some(-15),
    Some(14),
    Some(0),
    Some(-4),
    None,
];

fn decimal_rounding_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("DCM", DataType::Decimal128(9, 2), true),
        Field::new("X", DataType::Float64, true),
        Field::new("PLACES", DataType::Decimal128(9, 0), true),
        Field::new("BIG", DataType::Int64, true),
        Field::new("CNT", DataType::Int32, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(1..=8)),
            Arc::new(
                Decimal128Array::from(DECIMAL_ROUNDING_CENTS.to_vec())
                    .with_precision_and_scale(9, 2)
                    .expect("DECIMAL(9,2) is valid"),
            ),
            Arc::new(Float64Array::from(DECIMAL_ROUNDING_DOUBLES.to_vec())),
            Arc::new(
                Decimal128Array::from(DECIMAL_ROUNDING_PLACES.to_vec())
                    .with_precision_and_scale(9, 0)
                    .expect("DECIMAL(9,0) is valid"),
            ),
            Arc::new(Int64Array::from(ROUNDING_BIGINTS.to_vec())),
            Arc::new(Int32Array::from(ROUNDING_INTS.to_vec())),
        ],
    )
    .expect("decimal_rounding batch construction is infallible")
}

const STATS_FILES: i64 = 3;

/// #478 shape, one file per shard: Int64 and Int32 values whose squares overflow, constant groups
/// at 1e9 (BIGINT) and 1e12 (DECIMAL), a one-row group, an all-NULL group, and a group whose one
/// value sits beside a NULL-only shard. `E` is epoch milliseconds within one minute.
/// #475 shape: `X` holds DOUBLE values beyond and below DECIMAL(36), `H` an Int64 whose sums and
/// products leave Int64, and `W` a DECIMAL(36,6) whose first 300 rows overflow any sum.
fn stats_batch(file: i64) -> RecordBatch {
    let ks: Vec<i64> = (1..=3003).filter(|k| k % STATS_FILES == file).collect();
    let group = |k: i64| match k {
        ..=1500 => "A",
        1501..=2999 => "B",
        3000 => "S",
        3001 => "N",
        _ => "S2",
    };
    let col = |f: fn(i64) -> i64, single: i64| -> Vec<Option<i64>> {
        ks.iter()
            .map(|&k| match k {
                ..=3000 => Some(f(k)),
                3002 => Some(single),
                _ => None,
            })
            .collect()
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("K", DataType::Int64, false),
        Field::new("G", DataType::Utf8, false),
        Field::new("B", DataType::Int64, true),
        Field::new("C", DataType::Int64, true),
        Field::new("I", DataType::Int32, true),
        Field::new("D", DataType::Decimal128(18, 2), true),
        Field::new("F", DataType::Float64, true),
        Field::new("E", DataType::Int64, true),
        Field::new("X", DataType::Float64, true),
        Field::new("H", DataType::Int64, true),
        Field::new("W", DataType::Decimal128(36, 6), true),
    ]));
    let ints = col(|k| 50_000 + k, 77_777);
    let cents = col(
        |k| {
            if k <= 1500 {
                123_456_789_012_345
            } else {
                100_000_000 + 37 * k
            }
        },
        123_456_789_012,
    );
    let doubles = col(|k| k * 1_500_000, 0);
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ks.clone())),
            Arc::new(StringArray::from_iter_values(ks.iter().map(|&k| group(k)))),
            Arc::new(Int64Array::from(col(
                |k| 100_000_000 + k * 100_000,
                123_456_789_012,
            ))),
            Arc::new(Int64Array::from(col(
                |k| if k <= 1500 { 1_000_000_007 } else { k },
                123_456_789_012,
            ))),
            Arc::new(Int32Array::from_iter(
                ints.iter().map(|v| v.map(|v| v as i32)),
            )),
            Arc::new(
                Decimal128Array::from_iter(cents.iter().map(|v| v.map(i128::from)))
                    .with_precision_and_scale(18, 2)
                    .expect("DECIMAL(18,2) is valid"),
            ),
            Arc::new(Float64Array::from_iter(
                doubles.iter().map(|v| v.map(|v| v as f64)),
            )),
            Arc::new(Int64Array::from(col(
                |k| 1_767_225_600_000 + k * 7_919 % 60_000,
                1_767_225_600_000,
            ))),
            Arc::new(Float64Array::from_iter(ks.iter().map(|&k| {
                let x = match k {
                    1 => 1e300,
                    2 => 1e-20,
                    3 => 0.1,
                    4 => 2.5,
                    _ => k as f64 * 0.25,
                };
                (k != 3001).then_some(x)
            }))),
            Arc::new(Int64Array::from_iter(
                ks.iter()
                    .map(|&k| (k != 3001).then_some(4_000_000_000_000_000_000)),
            )),
            Arc::new(
                Decimal128Array::from_iter(ks.iter().map(|&k| {
                    let w = if k <= 300 {
                        10i128.pow(36) - 1
                    } else {
                        i128::from(k) * 1_000_001
                    };
                    (k != 3001).then_some(w)
                }))
                .with_precision_and_scale(36, 6)
                .expect("DECIMAL(36,6) is valid"),
            ),
        ],
    )
    .expect("stats batch construction is infallible")
}

/// Broadcast-join dimension for `STATS`: one small file, so it is the broadcast side.
fn stats_dim_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("DK", DataType::Int64, false),
        Field::new("DD", DataType::Decimal128(10, 2), true),
        Field::new("DH", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(
                Decimal128Array::from(vec![10i128, 250, 700])
                    .with_precision_and_scale(10, 2)
                    .expect("DECIMAL(10,2) is valid"),
            ),
            Arc::new(Int64Array::from(vec![4_000_000_000_000_000_000, 2, 7])),
        ],
    )
    .expect("stats dimension batch construction is infallible")
}

fn write_delta_caveat_fixture() {
    let base = format!("{BASE_DIRECT}delta_caveat");
    write_parquet_fixture(&format!("{base}/file1.parquet"), discovery_id_batch(10));
    write_parquet_fixture(&format!("{base}/file2.parquet"), discovery_id_batch(20));

    let version0 = concat!(
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        "\n",
        r#"{"metaData":{"id":"direct-caveat","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"ID\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":0}}"#,
        "\n",
        r#"{"add":{"path":"file1.parquet","partitionValues":{},"size":256,"modificationTime":0,"dataChange":true}}"#,
        "\n",
        r#"{"add":{"path":"file2.parquet","partitionValues":{},"size":256,"modificationTime":0,"dataChange":true}}"#,
    );
    let version1 = r#"{"remove":{"path":"file2.parquet","deletionTimestamp":0,"dataChange":true}}"#;

    put_fixture_object(
        &format!("{base}/_delta_log/00000000000000000000.json"),
        version0.into(),
    );
    put_fixture_object(
        &format!("{base}/_delta_log/00000000000000000001.json"),
        version1.into(),
    );
}

fn write_all_fixtures() {
    write_parquet_fixture(
        &format!("{BASE_DIRECT}events/file1.parquet"),
        events_batch(&[1, 2, 3]),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}events/file2.parquet"),
        events_batch(&[4, 5]),
    );

    write_parquet_fixture(
        &format!("{BASE_DIRECT}nested/A/p1.parquet"),
        nested_batch(1, "from-a"),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}nested/B/p2.parquet"),
        nested_batch(2, "from-b"),
    );

    // The narrow file must sort first: MERGE_SCHEMA = 'FALSE' samples the first-listed file.
    write_parquet_fixture(
        &format!("{BASE_DIRECT}widened/file1.parquet"),
        widened_narrow_file(),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}widened/file2.parquet"),
        widened_wide_file(),
    );

    write_parquet_fixture(
        &format!("{BASE_DIRECT}missing_col/file1.parquet"),
        missing_col_file1(),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}missing_col/file2.parquet"),
        missing_col_file2(),
    );

    // More files than the footer fan-out, the first with the slowest footer read, so a fold in
    // completion order would declare the columns out of listing order.
    for file in 0..MANY_FILES {
        let properties = if file == 0 {
            footer_past_the_read_hint()
        } else {
            WriterProperties::default()
        };
        put_fixture_object(
            &format!("{BASE_DIRECT}missing_col_many/file{file:02}.parquet"),
            encode_parquet_with(&own_column_file(file), properties),
        );
    }

    write_parquet_fixture(
        &format!("{BASE_DIRECT}complex/file1.parquet"),
        complex_batch(),
    );

    write_parquet_fixture(
        &format!("{BASE_DIRECT}all_types/file1.parquet"),
        all_types_batch(),
    );
    put_fixture_object(
        &format!("{BASE_DIRECT}annotated_types/file1.parquet"),
        annotated_types_bytes(),
    );

    write_parquet_fixture(
        &format!("{BASE_DIRECT}event_labels/file1.parquet"),
        event_labels_batch(),
    );

    write_parquet_fixture(
        &format!("{BASE_DIRECT}date_range/file1.parquet"),
        date_range_batch(),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}decimal_rounding/file1.parquet"),
        decimal_rounding_batch(),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}stored_numerics/file1.parquet"),
        stored_numerics_batch(),
    );

    for file in 0..STATS_FILES {
        write_parquet_fixture(
            &format!("{BASE_DIRECT}stats/part-{file}.parquet"),
            stats_batch(file),
        );
    }

    write_parquet_fixture(
        &format!("{BASE_DIRECT}stats_dim/p.parquet"),
        stats_dim_batch(),
    );
    write_delta_caveat_fixture();

    write_parquet_fixture(
        &format!("{BASE_DIRECT}sales/year=2026/month=09/p1.parquet"),
        discounted_sales_batch(&[1, 2]),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}sales/year=2025/month=__HIVE_DEFAULT_PARTITION__/p2.parquet"),
        sales_batch(&[3]),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}sales/year=2024/month=01/p3.parquet"),
        sales_batch(&[4]),
    );

    write_parquet_fixture(
        &format!("{BASE_DIRECT}encoded/region=a%2Fb/p.parquet"),
        discovery_id_batch(1),
    );

    // The plain directory must list first so MERGE_SCHEMA = 'FALSE' samples it.
    write_parquet_fixture(
        &format!("{BASE_DIRECT}mixed/A/p.parquet"),
        discovery_id_batch(1),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}mixed/year=2026/p.parquet"),
        discovery_id_batch(2),
    );

    for (id, region) in (1..).zip(REGION_VALUES) {
        write_parquet_fixture(
            &format!("{BASE_DIRECT}regions/region={region}/p.parquet"),
            regions_batch(id),
        );
    }

    write_parquet_fixture(
        &format!("{BASE_DIRECT}loose.parquet"),
        discovery_id_batch(999),
    );
    write_parquet_fixture(
        &format!("{BASE_DIRECT}empty/_SUCCESS"),
        discovery_id_batch(0),
    );

    // Isolated root (as is BASE_COLLISION_MISSING): it fails enumeration, so it must
    // not share a base path with any passing scenario.
    write_parquet_fixture(
        &format!("{BASE_INCOMPATIBLE}incompatible/file1.parquet"),
        incompatible_file1(),
    );
    write_parquet_fixture(
        &format!("{BASE_INCOMPATIBLE}incompatible/file2.parquet"),
        incompatible_file2(),
    );

    write_parquet_fixture(
        &format!("{BASE_DIRECT}collision_override/k=1/p.parquet"),
        stored_k_batch(1, 99),
    );

    write_parquet_fixture(
        &format!("{BASE_COLLISION_MISSING}collision_missing_segment/k=1/p1.parquet"),
        stored_k_batch(1, 99),
    );
    write_parquet_fixture(
        &format!("{BASE_COLLISION_MISSING}collision_missing_segment/p2.parquet"),
        stored_k_batch(2, 42),
    );

    write_parquet_fixture(
        &format!("{BASE_DISCOVERY}orders/file.parquet"),
        discovery_id_batch(100),
    );
    write_parquet_fixture(
        &format!("{BASE_DISCOVERY}deep/y=2026/p.parquet"),
        discovery_id_batch(200),
    );
    write_parquet_fixture(
        &format!("{BASE_DISCOVERY}sub/orders_eu/file.parquet"),
        discovery_id_batch(300),
    );
    write_parquet_fixture(
        &format!("{BASE_DISCOVERY}empty/_SUCCESS"),
        discovery_id_batch(0),
    );
    write_parquet_fixture(
        &format!("{BASE_DISCOVERY}hidden_only/_staging/p.parquet"),
        discovery_id_batch(0),
    );
    write_parquet_fixture(
        &format!("{BASE_DISCOVERY}notes.parquet"),
        discovery_id_batch(0),
    );
}

fn string_column<C: FromIterator<String>>(conn: &mut ExaConn, sql: &str) -> C {
    conn.query_columns(sql)[0]
        .iter()
        .map(value_to_string)
        .collect()
}

fn served_tables(conn: &mut ExaConn, vs_name: &str) -> Vec<String> {
    string_column(
        conn,
        &format!(
            "SELECT TABLE_NAME FROM SYS.EXA_ALL_TABLES WHERE TABLE_SCHEMA='{vs_name}' ORDER BY TABLE_NAME"
        ),
    )
}

fn declared_columns(conn: &mut ExaConn, vs_name: &str, table: &str) -> Vec<String> {
    string_column(
        conn,
        &format!(
            "SELECT COLUMN_NAME FROM SYS.EXA_ALL_COLUMNS \
             WHERE COLUMN_SCHEMA='{vs_name}' AND COLUMN_TABLE='{table}' \
             ORDER BY COLUMN_ORDINAL_POSITION"
        ),
    )
}

#[test]
fn raw_parquet_fixtures_are_physically_the_types_they_declare() {
    setup();

    let bytes = get_fixture_object(&format!("{BASE_DIRECT}events/file1.parquet"));
    let reader = SerializedFileReader::new(bytes).expect("open committed raw-Parquet fixture file");
    let schema_descr = reader.metadata().file_metadata().schema_descr();

    let physical = |name: &str| {
        schema_descr
            .columns()
            .iter()
            .find(|c| c.name().eq_ignore_ascii_case(name))
            .unwrap_or_else(|| panic!("fixture must carry column {name}"))
            .physical_type()
    };

    assert_eq!(physical("EVENT_ID").to_string(), "INT64");
    assert_eq!(physical("NAME").to_string(), "BYTE_ARRAY");
    assert_eq!(physical("EVENT_DATE").to_string(), "INT32");
    assert_eq!(physical("EVENT_TS").to_string(), "INT64");
    assert_eq!(physical("IS_ACTIVE").to_string(), "BOOLEAN");
    assert_eq!(physical("SCORE").to_string(), "DOUBLE");
}

#[test]
fn events_directory_declares_and_returns_mixed_types_across_both_files() {
    setup();
    let mut conn = exa_conn();

    for (column, expected) in [
        ("EVENT_ID", "DECIMAL(20,0)"),
        ("NAME", VARCHAR_JSON),
        ("EVENT_DATE", "DATE"),
        ("AMOUNT", "DECIMAL(10,2)"),
        ("IS_ACTIVE", "BOOLEAN"),
        ("SCORE", "DOUBLE"),
    ] {
        assert_eq!(
            declared_type(&mut conn, VS_DIRECT, "EVENTS", column),
            expected,
            "EVENTS.{column}"
        );
    }
    assert_eq!(
        declared_type(&mut conn, VS_DIRECT, "EVENTS", "EVENT_TS"),
        TimestampUnitExpectations::for_engine(&mut conn).us.0,
        "EVENTS.EVENT_TS is a microsecond Parquet timestamp"
    );

    let cols = conn.query_columns(&format!(
        "SELECT EVENT_ID, NAME, IS_ACTIVE, SCORE FROM {} ORDER BY EVENT_ID",
        vs_table(VS_DIRECT, "EVENTS")
    ));
    assert_eq!(
        cols[0].len(),
        5,
        "events/ must return the union of both files' rows"
    );
    for row in 0..5 {
        let id = parse_int(&cols[0][row]);
        assert_eq!(id, (row as i64) + 1);
        assert_eq!(value_to_string(&cols[1][row]), EVENT_NAMES[row]);
        assert_eq!(cols[2][row].as_bool(), Some(EVENT_ACTIVE[row]));
        assert!((parse_numeric(&cols[3][row]) - EVENT_SCORES[row]).abs() < 1e-9);
    }

    let non_null_count = conn.query_columns(&format!(
        "SELECT COUNT(*) FROM {} WHERE EVENT_DATE IS NOT NULL AND EVENT_TS IS NOT NULL AND AMOUNT IS NOT NULL",
        vs_table(VS_DIRECT, "EVENTS")
    ));
    assert_eq!(parse_int(&non_null_count[0][0]), 5);
}

#[test]
fn nested_directory_unions_subdirectory_files_with_zero_partition_columns() {
    setup();
    let mut conn = exa_conn();

    let column_count = conn.query_columns(&format!(
        "SELECT COUNT(*) FROM SYS.EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA='{VS_DIRECT}' AND COLUMN_TABLE='NESTED'"
    ));
    assert_eq!(
        parse_int(&column_count[0][0]),
        2,
        "NESTED must declare exactly ID and VALUE"
    );

    let cols = conn.query_columns(&format!(
        "SELECT ID, \"VALUE\" FROM {} ORDER BY ID",
        vs_table(VS_DIRECT, "NESTED")
    ));
    assert_eq!(cols[0].len(), 2);
    assert_eq!(parse_int(&cols[0][0]), 1);
    assert_eq!(value_to_string(&cols[1][0]), "from-a");
    assert_eq!(parse_int(&cols[0][1]), 2);
    assert_eq!(value_to_string(&cols[1][1]), "from-b");
}

#[test]
fn complex_directory_declares_varchar_and_returns_parseable_json() {
    setup();
    let mut conn = exa_conn();

    for column in ["TAGS", "ADDRESS", "ATTRS"] {
        let ty = declared_type(&mut conn, VS_DIRECT, "COMPLEX", column);
        assert!(
            ty.starts_with("VARCHAR(2000000)"),
            "COMPLEX.{column} must declare VARCHAR(2000000), got {ty}"
        );
    }

    let cols = conn.query_columns(&format!(
        "SELECT ID, TAGS, ADDRESS, ATTRS FROM {} ORDER BY ID",
        vs_table(VS_DIRECT, "COMPLEX")
    ));
    assert_eq!(cols[0].len(), 2);

    let tags0: serde_json::Value = serde_json::from_str(
        cols[1][0]
            .as_str()
            .expect("TAGS row 0 must be a JSON string"),
    )
    .expect("TAGS row 0 must parse as JSON");
    assert_eq!(tags0, serde_json::json!(["x", "y"]));

    let address0: serde_json::Value = serde_json::from_str(
        cols[2][0]
            .as_str()
            .expect("ADDRESS row 0 must be a JSON string"),
    )
    .expect("ADDRESS row 0 must parse as JSON");
    assert_eq!(
        address0,
        serde_json::json!({"STREET": "Main St", "CITY": "Town"})
    );

    let attrs0: serde_json::Value = serde_json::from_str(
        cols[3][0]
            .as_str()
            .expect("ATTRS row 0 must be a JSON string"),
    )
    .expect("ATTRS row 0 must parse as JSON");
    assert_eq!(attrs0, serde_json::json!({"a": "1", "b": "2"}));

    assert!(cols[1][1].is_null(), "TAGS row 1 must be SQL NULL");
    assert!(cols[2][1].is_null(), "ADDRESS row 1 must be SQL NULL");
    assert!(cols[3][1].is_null(), "ATTRS row 1 must be SQL NULL");
}

/// Scenario: In-range Decimal128 maps to a precise Exasol DECIMAL
/// Scenario: Out-of-range Decimal128 falls back to VARCHAR via JSON
/// Scenario: A Parquet-sourced column maps through the Arrow-input direction
/// Scenario: A direct-storage Parquet timestamp declares the precision of its unit
/// Scenario: A timestamp filter compares at full precision
#[test]
fn all_types_directories_declare_and_return_their_mapped_values() {
    setup();
    let mut conn = exa_conn();

    let units = TimestampUnitExpectations::for_engine(&mut conn);
    assert_type_matrix(
        &mut conn,
        VS_DIRECT,
        "ALL_TYPES",
        &[
            reads("ID", "DECIMAL(20,0)", ALL_TYPES_IDS_TEXT),
            reads("C_INT8", "DECIMAL(3,0)", INT8_VALUES_TEXT),
            reads("C_INT16", "DECIMAL(5,0)", INT16_VALUES_TEXT),
            reads("C_INT32", "DECIMAL(10,0)", INT32_VALUES_TEXT),
            reads("C_UINT8", "DECIMAL(3,0)", [Some("255"), Some("0"), None]),
            reads("C_UINT16", "DECIMAL(5,0)", [Some("65535"), Some("0"), None]),
            reads(
                "C_UINT32",
                "DECIMAL(20,0)",
                [Some("4294967295"), Some("0"), None],
            ),
            reads(
                "C_UINT64",
                "DECIMAL(20,0)",
                [Some("18446744073709551615"), Some("0"), None],
            ),
            reads("C_FLOAT32", "DOUBLE", FLOAT32_VALUES_TEXT),
            reads("C_LARGEUTF8", VARCHAR_JSON, TEXT_VALUES_TEXT),
            reads(
                "C_DECIMAL128_18_0",
                "DECIMAL(18,0)",
                DECIMAL_18_0_VALUES_TEXT,
            ),
            reads(
                "C_DECIMAL128_36_6",
                "DECIMAL(36,6)",
                DECIMAL_36_6_VALUES_TEXT,
            ),
            reads(
                "C_DECIMAL128_38_10",
                VARCHAR_JSON,
                DECIMAL_38_10_VALUES_TEXT,
            ),
            reads("C_DECIMAL256_50_2", VARCHAR_JSON, DECIMAL_10_2_VALUES_TEXT),
            reads(
                "C_TIME32",
                VARCHAR_JSON,
                [Some("12:34:56"), Some("00:00:00"), None],
            ),
            reads("C_TIME64", VARCHAR_JSON, TIME64_VALUES_TEXT),
            reads(
                "C_DURATION",
                VARCHAR_JSON,
                [
                    Some("0 days 0 hours 0 mins 1.500000 secs"),
                    Some("0 days 0 hours 0 mins 0.000000 secs"),
                    None,
                ],
            ),
            reads(
                "C_INTERVAL",
                VARCHAR_JSON,
                [Some("1 days 2.000 secs"), Some("0 secs"), None],
            ),
            reads("C_BINARY", VARCHAR_JSON, BINARY_VALUES_TEXT),
            reads("C_LARGEBINARY", VARCHAR_JSON, BINARY_VALUES_TEXT),
            reads("C_FIXEDSIZEBINARY", "VARCHAR(32)", FIXED_16_VALUES_TEXT),
            reads("C_STRUCT_BINARY", VARCHAR_JSON, STRUCT_BINARY_VALUES_TEXT),
            reads("C_TS_MS", units.ms.0, units.ms.1),
            reads("C_TS_US", units.us.0, units.us.1),
            reads("C_TS_NS", units.ns.0, units.ns.1),
            reads("C_TSTZ_MS", units.ms.0, units.ms.1),
            reads("C_TSTZ_US", units.us.0, units.us.1),
            reads("C_TSTZ_NS", units.ns.0, units.ns.1),
        ],
    );
    assert_decimal_orders_numerically(&mut conn, VS_DIRECT, "ALL_TYPES", "C_DECIMAL128_18_0");
    assert_type_matrix(
        &mut conn,
        VS_DIRECT,
        "ANNOTATED_TYPES",
        &[
            reads("ID", "DECIMAL(20,0)", ALL_TYPES_IDS_TEXT),
            reads("C_ENUM", VARCHAR_JSON, [Some("red"), Some("green"), None]),
            reads("C_BSON", VARCHAR_JSON, BSON_VALUES_TEXT),
            reads("C_UUID", "VARCHAR(32)", FIXED_16_VALUES_TEXT),
            reads(
                "C_INT96",
                units.us.0,
                [
                    Some("2024-01-15 10:30:45.000000"),
                    Some("1970-01-01 00:00:00.000000"),
                    None,
                ],
            ),
            reads("C_BYTE_ARRAY", VARCHAR_JSON, LEGACY_TEXT_VALUES_HEX),
            refuses(
                "C_STRUCT_ENUM",
                VARCHAR_JSON,
                &["member 'c_struct_enum.k'", "type 'enum'"],
            ),
        ],
    );

    if engine_honors_declared_precision(&mut conn) {
        let all_types = vs_table(VS_DIRECT, "ALL_TYPES");
        assert_filters_match_native_copy(
            &mut conn,
            &all_types,
            "C_TS_MS, C_TS_US, C_TS_NS, C_TSTZ_MS, C_TSTZ_NS",
            TIMESTAMP_UNIT_FILTERS,
        );
        conn.execute("ALTER SESSION SET NLS_TIMESTAMP_FORMAT='YYYY-MM-DD HH24:MI:SS.FF9'");
        let nanos = conn.query_columns(&format!(
            "SELECT C_TS_NS, C_TSTZ_NS FROM {all_types} WHERE ID = 1"
        ));
        for column in &nanos {
            assert_eq!(value_to_string(&column[0]), "2025-06-01 00:00:00.123456789");
        }
    }
}

const BSON_VALUES_TEXT: [Option<&str>; 3] = [Some("0500000000"), Some("0500000000"), None];

/// `legacy-a` and `legacy-b`, which a legacy writer stored without the string annotation.
const LEGACY_TEXT_VALUES_HEX: [Option<&str>; 3] =
    [Some("6c65676163792d61"), Some("6c65676163792d62"), None];

/// Scenario: A binary column reads as lowercase hex on every source
/// Scenario: A filter on a binary column selects what native Exasol selects over the hex text
#[test]
fn direct_storage_binary_columns_read_and_filter_as_lowercase_hex() {
    setup();
    let mut conn = exa_conn();
    let all_types = vs_table(VS_DIRECT, "ALL_TYPES");

    assert_binary_columns_match_native_copy(
        &mut conn,
        &all_types,
        &["C_BINARY", "C_LARGEBINARY"],
        &["C_FIXEDSIZEBINARY"],
    );
    assert_hex_literal_compares_bytes(&mut conn, &all_types, "C_LARGEBINARY", "00abff");
}

/// Restores the shared schema's hex rendering, also when an assertion fails.
struct BinaryAsStringReset;

impl Drop for BinaryAsStringReset {
    fn drop(&mut self) {
        exa_conn().try_execute(&format!(
            "ALTER VIRTUAL SCHEMA {VS_DIRECT} SET BINARY_AS_STRING = 'FALSE'"
        ));
    }
}

/// Scenario: BINARY_AS_STRING reads a variable-length binary column as UTF-8 text
#[test]
fn binary_as_string_reads_variable_length_binary_columns_as_text() {
    setup();
    let mut conn = exa_conn();
    let annotated = vs_table(VS_DIRECT, "ANNOTATED_TYPES");
    let all_types = vs_table(VS_DIRECT, "ALL_TYPES");

    let _reset = BinaryAsStringReset;
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS_DIRECT} SET BINARY_AS_STRING = 'TRUE'"
    ));
    assert_text_columns(
        &mut conn,
        &format!("SELECT C_BYTE_ARRAY, C_UUID FROM {annotated} ORDER BY ID"),
        &[
            [Some("legacy-a"), Some("legacy-b"), None],
            FIXED_16_VALUES_TEXT,
        ],
    );
    assert_text_columns(
        &mut conn,
        &format!("SELECT ID FROM {annotated} WHERE C_BYTE_ARRAY = 'legacy-b'"),
        &[[Some("2")]],
    );
    assert_text_columns(
        &mut conn,
        &format!("SELECT C_STRUCT_BINARY FROM {all_types} ORDER BY ID"),
        &[STRUCT_BINARY_VALUES_TEXT],
    );
    for sql in [
        format!("SELECT C_BINARY FROM {all_types}"),
        format!("SELECT COUNT(*) FROM {all_types} WHERE C_BINARY LIKE 'a%'"),
    ] {
        assert_query_fails(&mut conn, &sql, &["column 'C_BINARY'", "not valid UTF-8"]);
    }

    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS_DIRECT} SET BINARY_AS_STRING = 'FALSE'"
    ));
    assert_text_columns(
        &mut conn,
        &format!("SELECT C_BYTE_ARRAY FROM {annotated} ORDER BY ID"),
        &[LEGACY_TEXT_VALUES_HEX],
    );
}

const TIMESTAMP_UNIT_FILTERS: &[&str] = &[
    "C_TS_MS = TIMESTAMP '2025-06-01 00:00:00.123000000'",
    "C_TS_MS = TIMESTAMP '2025-06-01 00:00:00.123500'",
    "C_TS_MS <> TIMESTAMP '2025-06-01 00:00:00.123500'",
    "NOT (C_TS_MS = TIMESTAMP '2025-06-01 00:00:00.123500')",
    "C_TS_MS < TIMESTAMP '2025-06-01 00:00:00.123500'",
    "C_TS_MS <= TIMESTAMP '2025-06-01 00:00:00.122500'",
    "C_TS_MS > TIMESTAMP '2025-06-01 00:00:00.122500'",
    "C_TS_MS >= TIMESTAMP '2025-06-01 00:00:00.123500'",
    "TIMESTAMP '2025-06-01 00:00:00.123500' > C_TS_MS",
    "C_TS_MS BETWEEN TIMESTAMP '2025-06-01 00:00:00.122500' \
     AND TIMESTAMP '2025-06-01 00:00:00.123500'",
    "C_TS_MS NOT BETWEEN TIMESTAMP '2025-06-01 00:00:00.123100' \
     AND TIMESTAMP '2025-06-01 00:00:00.123500'",
    "C_TS_MS IN (TIMESTAMP '2025-06-01 00:00:00.123500', TIMESTAMP '1970-01-01 00:00:00.000500')",
    "C_TS_MS NOT IN (TIMESTAMP '2025-06-01 00:00:00.123500', TIMESTAMP '1970-01-01 00:00:00')",
    "C_TS_MS IS NULL OR C_TS_MS = TIMESTAMP '2025-06-01 00:00:00.123500'",
    "C_TS_US = TIMESTAMP '2025-06-01 00:00:00.123456'",
    "C_TS_US = TIMESTAMP '2025-06-01 00:00:00.123456789'",
    "C_TS_US < TIMESTAMP '2025-06-01 00:00:00.123456001'",
    "C_TS_US >= TIMESTAMP '2025-06-01 00:00:00.123456001'",
    "C_TS_US IN (TIMESTAMP '2025-06-01 00:00:00.123456789', TIMESTAMP '1970-01-01 00:00:00')",
    "C_TS_NS = TIMESTAMP '2025-06-01 00:00:00.123456789'",
    "C_TS_NS = TIMESTAMP '2025-06-01 00:00:00.123456'",
    "C_TS_NS > TIMESTAMP '2025-06-01 00:00:00.123456'",
    "C_TSTZ_MS = TIMESTAMP '2025-06-01 00:00:00.123500'",
    "C_TSTZ_NS = TIMESTAMP '2025-06-01 00:00:00.123456789'",
    "C_TS_MS = C_TS_NS",
    "C_TS_US < C_TS_NS",
];

type DeclaredAndValues = (&'static str, [Option<&'static str>; 3]);

/// Declared type and six-digit wire render of each [`timestamp_unit_values`] unit.
struct TimestampUnitExpectations {
    ms: DeclaredAndValues,
    us: DeclaredAndValues,
    ns: DeclaredAndValues,
}

impl TimestampUnitExpectations {
    fn for_engine(conn: &mut ExaConn) -> Self {
        let read = |first| [Some(first), Some("1970-01-01 00:00:00.000000"), None];
        let ms = ("TIMESTAMP(3)", read("2025-06-01 00:00:00.123000"));
        if !engine_honors_declared_precision(conn) {
            return Self { ms, us: ms, ns: ms };
        }
        Self {
            ms,
            us: ("TIMESTAMP(6)", read("2025-06-01 00:00:00.123456")),
            // The wire renders six digits; the FF9 check reads the rest.
            ns: ("TIMESTAMP(9)", read("2025-06-01 00:00:00.123456")),
        }
    }
}

#[test]
fn loose_file_and_empty_directory_serve_no_table() {
    setup();
    let mut conn = exa_conn();
    let tables = served_tables(&mut conn, VS_DIRECT);
    assert!(!tables.contains(&"LOOSE".to_string()));
    assert!(!tables.contains(&"EMPTY".to_string()));
    assert!(tables.contains(&"EVENTS".to_string()));
}

#[test]
fn widened_columns_declare_the_wider_type_and_every_row_reads_back() {
    setup();
    let mut conn = exa_conn();

    assert_eq!(
        declared_type(&mut conn, VS_DIRECT, "WIDENED", "QTY"),
        "DECIMAL(20,0)"
    );

    let cols = conn.query_columns(&format!(
        "SELECT ID, QTY, PRICE FROM {} ORDER BY ID",
        vs_table(VS_DIRECT, "WIDENED")
    ));
    assert_eq!(
        cols[0].len(),
        4,
        "widened/ must return the rows of both files"
    );
    let expected_qty = [10i64, 20, 5_000_000_000, 40];
    let expected_price = [1.5f64, 2.5, 3.5, 4.5];
    for row in 0..4 {
        assert_eq!(parse_int(&cols[1][row]), expected_qty[row]);
        assert!((parse_numeric(&cols[2][row]) - expected_price[row]).abs() < 1e-6);
    }
    assert_text_columns(
        &mut conn,
        &format!(
            "SELECT TO_CHAR(STAMP, 'YYYY-MM-DD HH24:MI:SS') FROM {} ORDER BY ID",
            vs_table(VS_DIRECT, "WIDENED")
        ),
        &[[
            Some("1969-12-31 00:00:00"),
            Some("2024-01-15 00:00:00"),
            Some("1970-01-01 00:00:01"),
            Some("1970-01-01 00:01:00"),
        ]],
    );
}

#[test]
fn a_date_outside_the_range_of_a_timestamp_ns_file_fails_the_query_that_reads_it() {
    setup();
    const BASE: &str = "s3://warehouse/direct_date_range/";
    const VS: &str = "VS_DIRECT_DATE_RANGE";
    // 9999-12-31.
    let far_future: ArrayRef = Arc::new(Date32Array::from(vec![2_932_896]));
    let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1_000_000_000]));
    for (file, stamp) in [("file1", far_future), ("file2", nanos)] {
        write_parquet_fixture(
            &format!("{BASE}t/{file}.parquet"),
            RecordBatch::try_from_iter([("STAMP", stamp)]).expect("one-column batch"),
        );
    }
    let mut conn = exa_conn();
    create_direct_vs(&mut conn, VS, "CONN_DIRECT_DATE_RANGE", BASE);

    assert_query_fails(
        &mut conn,
        &format!("SELECT STAMP FROM {}", vs_table(VS, "T")),
        &["'STAMP'", "2932896", "Timestamp(ns)"],
    );
}

/// Scenario: Footers fold into one schema under the proven-castable widening pairs
#[test]
fn missing_column_declares_the_union_and_nulls_the_absent_column() {
    setup();
    let mut conn = exa_conn();

    let cols = conn.query_columns(&format!(
        "SELECT A, B FROM {} ORDER BY A",
        vs_table(VS_DIRECT, "MISSING_COL")
    ));
    assert_eq!(cols[0].len(), 3);
    assert_eq!(value_to_string(&cols[1][0]), "x");
    assert_eq!(value_to_string(&cols[1][1]), "y");
    assert!(
        cols[1][2].is_null(),
        "the row from the B-less file must read NULL for B"
    );
    assert_eq!(parse_int(&cols[0][2]), 3);

    let expected: Vec<String> = std::iter::once("ID".to_string())
        .chain((0..MANY_FILES).map(|file| format!("C{file:02}")))
        .collect();
    assert_eq!(
        declared_columns(&mut conn, VS_DIRECT, "MISSING_COL_MANY"),
        expected,
        "the union declares each file's column in listing order"
    );
    let cols = conn.query_columns(&format!(
        "SELECT ID, C00, C19 FROM {} ORDER BY ID",
        vs_table(VS_DIRECT, "MISSING_COL_MANY")
    ));
    assert_eq!(cols[0].len(), MANY_FILES as usize);
    for (row, id) in cols[0].iter().enumerate() {
        let id = parse_int(id);
        assert_eq!(id, row as i64);
        for (column, owner) in [(1, 0), (2, 19)] {
            if id == owner {
                assert_eq!(parse_int(&cols[column][row]), owner * 10);
            } else {
                assert!(cols[column][row].is_null(), "row {id} must read NULL");
            }
        }
    }
}

/// Scenario: A table that cannot be read fails the request under every catalog kind
#[test]
fn incompatible_pair_fails_create_naming_column_and_files() {
    setup();
    let mut conn = exa_conn();

    let resp = try_create_direct_vs(
        &mut conn,
        VS_INCOMPATIBLE,
        CONN_INCOMPATIBLE,
        BASE_INCOMPATIBLE,
    );
    let msg = error_text(&resp, "CREATE over an incompatible file pair");
    assert_mentions(
        &msg,
        &[
            "table 'INCOMPATIBLE' cannot be read",
            "X",
            "file1.parquet",
            "file2.parquet",
            "TABLE_EXCLUDE",
        ],
    );
    assert!(
        !msg.contains("lhadminsecret123"),
        "error must not leak credential values: {msg}"
    );
}

#[test]
fn merge_schema_false_declares_the_narrow_sampled_type_and_refuses_a_wider_file_column() {
    setup();
    let mut conn = exa_conn();

    assert_eq!(
        declared_type(&mut conn, VS_DIRECT_NARROW, "WIDENED", "QTY"),
        "DECIMAL(10,0)",
        "MERGE_SCHEMA = 'FALSE' must declare the narrow (Int32) sampled type"
    );

    let cols = conn.query_columns(&format!(
        "SELECT ID FROM {} ORDER BY ID",
        vs_table(VS_DIRECT_NARROW, "WIDENED")
    ));
    let ids: Vec<i64> = cols[0].iter().map(parse_int).collect();
    assert_eq!(
        ids,
        vec![1, 2, 3, 4],
        "a column both files store at the declared type must return both files' rows"
    );

    let sql = format!(
        "SELECT ID, PRICE FROM {}",
        vs_table(VS_DIRECT_NARROW, "WIDENED")
    );
    let msg = error_text(&conn.try_execute(&sql), &sql);
    assert_mentions(
        &msg,
        &[
            "PRICE",
            "Float64",
            "Float32",
            &format!("{BASE_DIRECT}widened"),
        ],
    );
    assert!(
        !msg.contains("lhadminsecret123"),
        "error must not leak credential values: {msg}"
    );
}

#[test]
fn delta_directory_read_as_raw_parquet_returns_tombstoned_rows() {
    setup();
    let mut conn = exa_conn();

    let cols = conn.query_columns(&format!(
        "SELECT ID FROM {} ORDER BY ID",
        vs_table(VS_DIRECT, "DELTA_CAVEAT")
    ));
    let ids: Vec<i64> = cols[0].iter().map(parse_int).collect();
    assert_eq!(
        ids,
        vec![10, 20],
        "both file1 (current) and file2 (tombstoned by the transaction log) must be \
         returned, since a raw-Parquet read applies no remove action: {ids:?}"
    );
}

/// Scenario: Table naming and the identifier note round trip reuse the shared helpers
#[test]
fn discovery_scopes_to_first_level_directories_and_namespace_narrows_to_a_subtree() {
    setup();
    let mut conn = exa_conn();

    let tables = served_tables(&mut conn, VS_DISCOVERY);
    assert!(tables.contains(&"ORDERS".to_string()));
    assert!(tables.contains(&"DEEP".to_string()));
    assert!(!tables.contains(&"EMPTY".to_string()));
    assert!(!tables.contains(&"HIDDEN_ONLY".to_string()));
    assert!(
        !tables.contains(&"ORDERS_EU".to_string()),
        "sub/ is a table whose files live below it, not a namespace: {tables:?}"
    );

    let deep_cols = conn.query_columns(&format!(
        "SELECT ID, Y FROM {} ",
        vs_table(VS_DISCOVERY, "DEEP")
    ));
    assert_eq!(parse_int(&deep_cols[0][0]), 200);
    assert_eq!(value_to_string(&deep_cols[1][0]), "2026");
    assert_eq!(
        declared_columns(&mut conn, VS_DISCOVERY, "DEEP"),
        ["ID", "Y"],
        "a y=2026 path segment must become the partition column Y, after the Parquet column"
    );

    let ns_tables = served_tables(&mut conn, VS_DISCOVERY_NS);
    assert_eq!(ns_tables, vec!["ORDERS_EU".to_string()]);
    let ns_cols = conn.query_columns(&format!(
        "SELECT ID FROM {}",
        vs_table(VS_DISCOVERY_NS, "ORDERS_EU")
    ));
    assert_eq!(parse_int(&ns_cols[0][0]), 300);

    let empty_ns_tables = served_tables(&mut conn, VS_DISCOVERY_EMPTY_NS);
    assert!(
        empty_ns_tables.is_empty(),
        "a NAMESPACE naming an empty path must create with no tables"
    );
}

/// Scenario: An unparseable MERGE_SCHEMA or HIVE_PARTITIONING value is rejected, never defaulted
/// Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog
/// Scenario: Unusable OPA fields are rejected before any request
#[test]
fn malformed_connections_are_rejected_at_create_virtual_schema() {
    setup();
    let mut conn = exa_conn();

    let s3_secret = "SUPER_SECRET_S3_KEY";
    let azure_secret = "SUPER_SECRET_AZURE_KEY";

    let cases: Vec<(&str, String, CatalogConnectionPassword, &[&str])> = vec![
        (
            "REJECTS_WAREHOUSE",
            BASE_DISCOVERY.to_string(),
            CatalogConnectionPassword {
                warehouse: "s3://warehouse/".to_string(),
                secret_key: s3_secret.to_string(),
                ..direct_storage_password()
            },
            &["warehouse"],
        ),
        (
            "REJECTS_TOKEN",
            BASE_DISCOVERY.to_string(),
            CatalogConnectionPassword {
                token: Some("bogus-token".to_string()),
                secret_key: s3_secret.to_string(),
                ..direct_storage_password()
            },
            &["token"],
        ),
        (
            "REJECTS_PLAINTEXT_ABFS",
            "abfs://container@account.dfs.core.windows.net/lake".to_string(),
            CatalogConnectionPassword {
                account_name: Some("myaccount".to_string()),
                account_key: Some(azure_secret.to_string()),
                ..Default::default()
            },
            &["abfss"],
        ),
        (
            "REJECTS_EMPTY_ADDRESS",
            String::new(),
            CatalogConnectionPassword {
                secret_key: s3_secret.to_string(),
                ..direct_storage_password()
            },
            &["address", "storage base path"],
        ),
        (
            "REJECTS_LAKEKEEPER_POLICY",
            BASE_DISCOVERY.to_string(),
            CatalogConnectionPassword {
                secret_key: s3_secret.to_string(),
                ..direct_storage_password()
            }
            .with_permission_check("oidc~{{ user }}"),
            &[
                "permission_check = 'LAKEKEEPER' requires the Iceberg REST or the LAKEKEEPER catalog kind",
            ],
        ),
        (
            "REJECTS_OPA_POLICY",
            BASE_DISCOVERY.to_string(),
            CatalogConnectionPassword {
                secret_key: s3_secret.to_string(),
                ..direct_storage_password()
            }
            .with_opa_check("{{ user }}", "http://opa.invalid/v1/data/trino/allow"),
            &[
                "CONNECTION 'REJECTS_OPA_POLICY_CREDS'",
                "permission_check = 'OPA_TRINO' requires the Iceberg REST or the LAKEKEEPER catalog kind",
            ],
        ),
        (
            "REJECTS_AZURE_CREDS_ON_S3_SCHEME",
            "s3://warehouse/direct/".to_string(),
            CatalogConnectionPassword {
                account_name: Some("myaccount".to_string()),
                account_key: Some(azure_secret.to_string()),
                ..Default::default()
            },
            &["s3"],
        ),
    ];

    for (label, address, password, mentions) in cases {
        let conn_name = format!("{label}_CREDS");
        let resp = try_create_virtual_schema_with_password(
            &mut conn,
            &direct_vs(label, &conn_name),
            &address,
            &password,
        );
        let msg = error_text(&resp, label);
        assert!(
            !msg.contains(s3_secret),
            "{label} must not leak the S3 secret: {msg}"
        );
        assert!(
            !msg.contains(azure_secret),
            "{label} must not leak the Azure key: {msg}"
        );
        assert_mentions(&msg, mentions);
    }

    let resp = try_create_virtual_schema_with_password(
        &mut conn,
        &direct_vs(
            "REJECTS_MERGE_SCHEMA",
            "DIRECT_STORAGE_BAD_MERGE_SCHEMA_CREDS",
        )
        .with_merge_schema("NOTABOOL"),
        BASE_DISCOVERY,
        &direct_storage_password(),
    );
    let msg = error_text(&resp, "CREATE with MERGE_SCHEMA = 'NOTABOOL'");
    assert_mentions(
        &msg,
        &["'MERGE_SCHEMA' value 'NOTABOOL'", "'TRUE' and 'FALSE'"],
    );
    assert!(
        !msg.contains("invalid virtual schema properties:"),
        "MERGE_SCHEMA is checked by its own feature, not the property catalog: {msg}"
    );

    let resp = try_create_virtual_schema_with_password(
        &mut conn,
        &direct_vs(
            "REJECTS_HIVE_PARTITIONING",
            "DIRECT_STORAGE_BAD_HIVE_PARTITIONING_CREDS",
        )
        .with_hive_partitioning("NOTABOOL"),
        BASE_DISCOVERY,
        &direct_storage_password(),
    );
    let msg = error_text(&resp, "CREATE with HIVE_PARTITIONING = 'NOTABOOL'");
    assert_mentions(
        &msg,
        &["'HIVE_PARTITIONING' value 'NOTABOOL'", "'TRUE' and 'FALSE'"],
    );
    assert!(
        !msg.contains("invalid virtual schema properties:"),
        "HIVE_PARTITIONING is checked by its own feature, not the property catalog: {msg}"
    );
}

#[test]
fn projection_filter_and_limit_reach_the_scan() {
    setup();
    let mut conn = exa_conn();

    let sql = format!(
        "SELECT EVENT_ID, NAME FROM {} WHERE EVENT_ID > 2 ORDER BY EVENT_ID LIMIT 2",
        vs_table(VS_DIRECT, "EVENTS")
    );
    let cols = conn.query_columns(&sql);
    assert_eq!(cols[0].len(), 2);
    assert_eq!(parse_int(&cols[0][0]), 3);
    assert_eq!(value_to_string(&cols[1][0]), "carol");
    assert_eq!(parse_int(&cols[0][1]), 4);
    assert_eq!(value_to_string(&cols[1][1]), "dave");

    let pushed_sql = explain_virtual_sql(&mut conn, &sql);
    assert!(
        pushed_sql.to_uppercase().contains("EVENT_ID"),
        "pushed spec must carry the projected column: {pushed_sql}"
    );
    assert!(
        pushed_sql.contains("\"limit\":2"),
        "pushed spec must carry the limit: {pushed_sql}"
    );
    assert!(
        !pushed_sql.contains("\"filter\":null"),
        "pushed spec must carry the predicate: {pushed_sql}"
    );
}

#[test]
fn group_by_aggregate_matches_the_unpushed_answer() {
    setup();
    let mut conn = exa_conn();

    let table = vs_table(VS_DIRECT, "EVENTS");
    let single_group = conn.query_columns(&format!("SELECT COUNT(*), SUM(EVENT_ID) FROM {table}"));
    assert_eq!(parse_int(&single_group[0][0]), 5);
    assert_eq!(parse_int(&single_group[1][0]), 15);

    let raw = conn.query_columns(&format!("SELECT EVENT_ID, IS_ACTIVE FROM {table}"));
    let mut expected: std::collections::HashMap<bool, (i64, i64)> =
        std::collections::HashMap::new();
    for (id_cell, active_cell) in raw[0].iter().zip(raw[1].iter()) {
        let id = parse_int(id_cell);
        let active = active_cell.as_bool().expect("IS_ACTIVE must be boolean");
        let entry = expected.entry(active).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += id;
    }

    let grouped = conn.query_columns(&format!(
        "SELECT IS_ACTIVE, COUNT(*), SUM(EVENT_ID) FROM {table} GROUP BY IS_ACTIVE"
    ));
    assert_eq!(grouped[0].len(), expected.len());
    for ((active_cell, count_cell), sum_cell) in grouped[0]
        .iter()
        .zip(grouped[1].iter())
        .zip(grouped[2].iter())
    {
        let active = active_cell.as_bool().expect("IS_ACTIVE must be boolean");
        let count = parse_int(count_cell);
        let sum = parse_int(sum_cell);
        let (expected_count, expected_sum) = expected
            .get(&active)
            .unwrap_or_else(|| panic!("unexpected IS_ACTIVE group {active}"));
        assert_eq!(count, *expected_count);
        assert_eq!(sum, *expected_sum);
    }
}

/// Leading `keys` columns compare exactly; the rest within `rel_tol`, except that a native `0`
/// must come back as exactly `0`.
fn assert_matches_native(conn: &mut ExaConn, select: &str, tail: &str, keys: usize, rel_tol: f64) {
    let actual = conn.query_columns(&format!("SELECT {select} FROM {DIRECT_STATS} {tail}"));
    let expected = conn.query_columns(&format!("SELECT {select} FROM {STATS_ORACLE} {tail}"));
    assert_eq!(
        actual.iter().map(Vec::len).collect::<Vec<_>>(),
        expected.iter().map(Vec::len).collect::<Vec<_>>(),
        "shape must match native for {select} {tail}"
    );
    for (c, (got_col, want_col)) in actual.iter().zip(&expected).enumerate() {
        for (r, (got, want)) in got_col.iter().zip(want_col).enumerate() {
            let at = format!("column {c} row {r} of {select} {tail}");
            if c < keys || want.is_null() {
                assert_eq!(got, want, "{at}");
                continue;
            }
            let (got, want) = (parse_numeric(got), parse_numeric(want));
            if want == 0.0 {
                assert_eq!(got, 0.0, "{at} must be exactly 0");
            } else {
                assert!(
                    (got - want).abs() <= rel_tol * want.abs(),
                    "{at}: got {got}, native {want}"
                );
            }
        }
    }
}

const DIRECT_STATS: &str = "DIRECT_LAKEHOUSE.STATS";
const STATS_ORACLE: &str = "LHVS.DIRECT_STATS_ORACLE";
const DIRECT_STATS_DIM: &str = "DIRECT_LAKEHOUSE.STATS_DIM";
const STATS_DIM_ORACLE: &str = "LHVS.DIRECT_STATS_DIM_ORACLE";
const NUMERIC_OVERFLOW: &str = "data exception - numeric value out of range";
/// Native Exasol's overflow message carries neither detail, so one proves the scan raised it.
const SCAN_OVERFLOW_DETAILS: [&str; 2] = [
    "exceeds the 128-bit internal number representation",
    "exceeds DECIMAL(",
];
const STAT_SELECT: &str = "VAR_POP(B), STDDEV(B), VAR_SAMP(I), STDDEV_POP(I), VARIANCE(C), \
     STDDEV_SAMP(C), VAR_POP(D), STDDEV(D), VARIANCE(F), STDDEV_SAMP(F)";

/// Scenario: Decomposable statistical aggregate is pushed down via sufficient statistics
/// Scenario: Statistical aggregates match native Exasol where the values are large, constant, or single
#[test]
fn stat_aggregates_match_native_exasol() {
    setup();
    let mut conn = exa_conn();
    create_stats_oracles(&mut conn);

    let grouped = format!("SELECT G, {STAT_SELECT} FROM {DIRECT_STATS} GROUP BY G");
    let pushed = explain_virtual_sql(&mut conn, &grouped);
    for needle in [
        "PARTIAL_stat_mean_0",
        "PARTIAL_stat_m2_0",
        r#"OVER (PARTITION BY "GK_0")"#,
        "LAKEHOUSE_SCAN",
    ] {
        assert!(pushed.contains(needle), "missing {needle}:\n{pushed}");
    }
    let single = format!("SELECT {STAT_SELECT} FROM {DIRECT_STATS}");
    assert!(
        explain_virtual_sql(&mut conn, &single).contains("OVER ()"),
        "single-group merge must window over all partials"
    );

    assert_matches_native(
        &mut conn,
        &format!("G, {STAT_SELECT}"),
        "GROUP BY G ORDER BY G",
        1,
        1e-9,
    );
    assert_matches_native(&mut conn, STAT_SELECT, "", 0, 1e-9);
    for groups in ["'S'", "'S2'", "'N'", "'S2', 'N'"] {
        assert_matches_native(
            &mut conn,
            STAT_SELECT,
            &format!("WHERE G IN ({groups})"),
            0,
            1e-9,
        );
    }
    let having = "HAVING VARIANCE(C) = 0 AND STDDEV(D) = 0";
    for (select, tail, keys, rows) in [
        (
            "G, VARIANCE(C), STDDEV(D)",
            format!("GROUP BY G {having} ORDER BY G"),
            1,
            3,
        ),
        (
            "VARIANCE(C), STDDEV(D)",
            format!("WHERE G = 'A' {having}"),
            0,
            1,
        ),
        (
            "VARIANCE(C), STDDEV(D)",
            format!("WHERE G = 'B' {having}"),
            0,
            0,
        ),
    ] {
        let sql = format!("SELECT {select} FROM {DIRECT_STATS} {tail}");
        assert!(
            explain_virtual_sql(&mut conn, &sql).contains("PARTIAL_stat_m2_"),
            "HAVING must merge over the stat partials, not fall back: {sql}"
        );
        assert_eq!(conn.query_row_count(&sql), rows, "{sql}");
        assert_matches_native(&mut conn, select, &tail, keys, 0.0);
    }
    // Double precision loses digits when the mean is 1e8 times the deviation.
    assert_matches_native(
        &mut conn,
        "G, VAR_POP(E), STDDEV_SAMP(E)",
        "GROUP BY G ORDER BY G",
        1,
        1e-7,
    );
}

fn create_stats_oracles(conn: &mut ExaConn) {
    for (oracle, source, rows) in [
        (STATS_ORACLE, DIRECT_STATS, 3003),
        (STATS_DIM_ORACLE, DIRECT_STATS_DIM, 3),
    ] {
        conn.execute(&format!(
            "CREATE OR REPLACE TABLE {oracle} AS SELECT * FROM {source}"
        ));
        assert_eq!(
            parse_int(&conn.query_columns(&format!("SELECT COUNT(*) FROM {oracle}"))[0][0]),
            rows
        );
    }
}

/// `{T}` and `{D}` name the fact and dimension tables.
fn assert_same_as_native(conn: &mut ExaConn, template: &str, overflows: bool) {
    let mut run = |fact: &str, dim: &str| {
        let sql = template.replace("{T}", fact).replace("{D}", dim);
        let response = conn.try_execute(&sql);
        match response["status"].as_str() {
            Some("ok") => {
                Ok(conn.fetch_result_columns(&response["responseData"]["results"][0]["resultSet"]))
            }
            _ => Err(error_text(&response, &sql)),
        }
    };
    let pushed = run(DIRECT_STATS, DIRECT_STATS_DIM);
    let native = run(STATS_ORACLE, STATS_DIM_ORACLE);
    match (pushed, native) {
        (Ok(got), Ok(want)) if !overflows => assert_eq!(got, want, "{template}"),
        (Err(got), Err(want))
            if overflows
                && got.contains(NUMERIC_OVERFLOW)
                && SCAN_OVERFLOW_DETAILS.iter().any(|d| got.contains(d))
                && want.contains(NUMERIC_OVERFLOW) => {}
        (got, want) => panic!("{template}\nvirtual schema: {got:?}\nnative: {want:?}"),
    }
}

/// Scenario: DOUBLE combined with an exact number evaluates in DOUBLE
/// Scenario: Exact arithmetic and SUM do not wrap
/// Scenario: Exact overflow raises Exasol's numeric value out of range
/// Scenario: Wide exact operands compare exactly and combine in DOUBLE
/// Scenario: A fractional numeric literal compares exactly
#[test]
fn numeric_expressions_match_native_exasol() {
    setup();
    let mut conn = exa_conn();
    create_stats_oracles(&mut conn);

    let join = "SELECT K, DK FROM {T} JOIN {D} ON X = DD ORDER BY K, DK";
    assert!(
        has_broadcast_join_block(&explain_virtual_sql(
            &mut conn,
            &join
                .replace("{T}", DIRECT_STATS)
                .replace("{D}", DIRECT_STATS_DIM)
        )),
        "the DOUBLE = DECIMAL join must take the broadcast path"
    );

    let templates = [
        "SELECT K FROM {T} WHERE X = 0.1 ORDER BY K",
        "SELECT K FROM {T} WHERE D < X ORDER BY K",
        "SELECT K FROM {T} WHERE W > X AND K < 10 ORDER BY K",
        "SELECT K FROM {T} WHERE X IN (D, 0.1, 2.5) ORDER BY K",
        "SELECT K FROM {T} WHERE X BETWEEN 0 AND D AND K < 10 ORDER BY K",
        "SELECT K FROM {T} WHERE X > 1E299 OR X < 1.0000000000000001E-19 ORDER BY K",
        "SELECT K, CASE WHEN K < 3 THEN X ELSE D END, CASE X WHEN D THEN 1 ELSE 0 END \
         FROM {T} WHERE K < 6 ORDER BY K",
        "SELECT K, GREATEST(D, X), LEAST(W, X), NULLIF(X, D), COALESCE(X, D) \
         FROM {T} WHERE K < 6 OR K = 3001 ORDER BY K",
        "SELECT K, H * 3, H + H, -H - H, H * D, H * H * 10 - H * H * 10 \
         FROM {T} WHERE K < 4 OR K = 3001 ORDER BY K",
        "SELECT K, W + D, W - D * H, (D + 1) * (D - 1), W * 0.000001 \
         FROM {T} WHERE K BETWEEN 1501 AND 1503 ORDER BY K",
        "SELECT K, I * I, I * I * I, MOD(H * 10, 7), ABS(-H * 3), ROUND(H * 3, -1) \
         FROM {T} WHERE K < 3 OR K > 2998 ORDER BY K",
        "SELECT K FROM {T} WHERE H * 3 > 9000000000000000000 AND K < 5 ORDER BY K",
        "SELECT H * 3, COUNT(*) FROM {T} GROUP BY H * 3 ORDER BY 1",
        "SELECT SUM(H), SUM(H * 3), AVG(H), MIN(H * 3), MAX(H * I), COUNT(DISTINCT H * 3) FROM {T}",
        "SELECT G, SUM(H * 3), SUM(I * I), SUM(W) FROM {T} WHERE K > 300 \
         GROUP BY G ORDER BY G",
        join,
        "SELECT K, DK, H + DH, H * DK FROM {T} JOIN {D} ON H = DH WHERE K < 5 ORDER BY K, DK",
        "SELECT K, DK FROM {T} JOIN {D} ON K = DK WHERE X > DD ORDER BY K",
        "SELECT K FROM {T} WHERE W > H * H OR K = 7 ORDER BY K",
        "SELECT K FROM {T} WHERE W < H * H AND K < 5 ORDER BY K",
        "SELECT K FROM {T} WHERE W IN (H * H, 7.5, 7.000007) ORDER BY K",
        "SELECT K FROM {T} WHERE W BETWEEN 0 AND H * H AND K < 5 ORDER BY K",
        "SELECT K FROM {T} WHERE H * H * 10 > W AND K < 5 ORDER BY K",
        "SELECT K FROM {T} WHERE W * 100 < H * 250000000000 * 100 \
         AND K BETWEEN 299 AND 302 ORDER BY K",
        "SELECT K, GREATEST(W, H * H), CASE WHEN K < 3 THEN H * H ELSE W END, \
         COALESCE(W, H * H), NULLIF(W, H * H), NULLIF(W, X) \
         FROM {T} WHERE K < 5 OR K = 3001 ORDER BY K",
        "SELECT K FROM {T} WHERE H = 4000000000000000000.5",
        "SELECT K FROM {T} WHERE H > 3999999999999999999.5 AND K < 5 ORDER BY K",
        "SELECT K FROM {T} WHERE W > 123456789012345678901234567890.123455 \
         AND K BETWEEN 299 AND 302 ORDER BY K",
        "SELECT K FROM {T} WHERE W = 999999999999999999999999999999.999999 \
         AND K BETWEEN 299 AND 302 ORDER BY K",
        "SELECT K FROM {T} WHERE W IN (999999999999999999999999999999.999999, 302.000302) \
         AND K BETWEEN 299 AND 302 ORDER BY K",
        "SELECT K FROM {T} WHERE W BETWEEN 301.000301 AND 999999999999999999999999999999.999998 \
         AND K BETWEEN 299 AND 302 ORDER BY K",
        "SELECT K FROM {T} WHERE W <> 999999999999999999999999999999.999999 \
         AND K BETWEEN 299 AND 302 ORDER BY K",
        "SELECT K, W - 123456789012345678901234567890.1 FROM {T} \
         WHERE K BETWEEN 1501 AND 1503 ORDER BY K",
    ];
    map_cases(&templates, exa_conn, |conn, template| {
        assert_same_as_native(conn, template, false)
    });
    // Native AVG over DECIMAL is not correctly rounded and the split merge sums in another
    // order, so the two agree only to a few ULPs.
    assert_matches_native(&mut conn, "AVG(W)", "WHERE K <= 50", 0, 1e-15);
    for template in [
        "SELECT K, H * H * 100 FROM {T} WHERE K < 3",
        "SELECT K FROM {T} WHERE H * H * 100 > 0",
        "SELECT K, H * H * 10 FROM {T} WHERE K < 3",
        "SELECT SUM(W) FROM {T}",
        "SELECT G, SUM(W) FROM {T} GROUP BY G",
        "SELECT SUM(W * W) FROM {T}",
        "SELECT K, DK FROM {T} JOIN {D} ON H = DH WHERE K < 4 AND H * DH * 100 > 0",
    ] {
        assert_same_as_native(&mut conn, template, true);
    }
}

fn first_emitted_column(pushed_sql: &str) -> String {
    const MARKER: &str = "EMITS (\"";
    let start = pushed_sql
        .find(MARKER)
        .unwrap_or_else(|| panic!("no EMITS clause with a quoted column in:\n{pushed_sql}"))
        + MARKER.len();
    let len = pushed_sql[start..]
        .find('"')
        .unwrap_or_else(|| panic!("unterminated EMITS column name in:\n{pushed_sql}"));
    pushed_sql[start..start + len].to_string()
}

/// Scenario: A DATE value outside Exasol's DATE range fails the query
#[test]
fn out_of_range_date_fails_the_query_on_every_emit_path() {
    setup();
    let mut conn = exa_conn();
    let table = vs_table(VS_DIRECT, "DATE_RANGE");

    assert_reads(
        &mut conn,
        "in-range rows, including both range bounds",
        &format!("SELECT ID, STORED_DATE FROM {table} WHERE ID IN (1, 2, 3) ORDER BY ID"),
        &[
            &[Some("1"), Some("2"), Some("3")],
            &[Some("2024-01-01"), Some("0001-01-01"), Some("9999-12-31")],
        ],
    );
    assert_reads(
        &mut conn,
        "in-range MIN and MAX",
        &format!("SELECT MIN(STORED_DATE), MAX(STORED_DATE) FROM {table} WHERE ID IN (1, 2, 3)"),
        &[&[Some("0001-01-01")], &[Some("9999-12-31")]],
    );

    assert_reads(
        &mut conn,
        "in-range group keys, including both range bounds",
        &format!(
            "SELECT STORED_DATE, COUNT(*) FROM {table} WHERE ID IN (1, 2, 3) \
             GROUP BY STORED_DATE ORDER BY STORED_DATE"
        ),
        &[
            &[Some("0001-01-01"), Some("2024-01-01"), Some("9999-12-31")],
            &[Some("1"), Some("1"), Some("1")],
        ],
    );

    assert_fails_naming(
        &mut conn,
        "raw row",
        &format!("SELECT ID, STORED_DATE FROM {table} WHERE ID = 4"),
        &["STORED_DATE", "100000000"],
    );

    for (aggregate, stored_days) in [("MAX", "100000000"), ("MIN", "-719163")] {
        let sql = format!("SELECT {aggregate}(STORED_DATE) FROM {table}");
        let pushed = explain_virtual_sql(&mut conn, &sql);
        assert!(
            pushed.contains("\"aggregates\":[") && pushed.contains("PARTIAL_"),
            "{aggregate} must take the partial-aggregate path, got:\n{pushed}"
        );
        let partial = first_emitted_column(&pushed);
        assert_fails_naming(
            &mut conn,
            &format!("{aggregate} result"),
            &sql,
            &[&partial, stored_days],
        );
    }

    let grouped = format!(
        "SELECT STORED_DATE, COUNT(*) FROM {table} WHERE ID IN (1, 4) GROUP BY STORED_DATE"
    );
    let grouped_pushed = explain_virtual_sql(&mut conn, &grouped);
    assert!(
        grouped_pushed.contains("\"group_keys\":[") && grouped_pushed.contains("GK_0"),
        "GROUP BY must take the grouped partial-aggregate path, got:\n{grouped_pushed}"
    );
    let group_key = first_emitted_column(&grouped_pushed);
    assert_fails_naming(&mut conn, "group key", &grouped, &[&group_key, "100000000"]);

    assert_reads(
        &mut conn,
        "a filter that does not emit the value",
        &format!("SELECT ID FROM {table} WHERE STORED_DATE > DATE '9999-12-31' ORDER BY ID"),
        &[&[Some("4"), Some("5")]],
    );
}

/// Scenario: Operands without nanoseconds meet at the finer unit
#[test]
fn placeholder_dates_meet_timestamps_like_native() {
    setup();
    let mut conn = exa_conn();
    let table = vs_table(VS_DIRECT, "DATE_RANGE");
    let oracle = "LHVS.DIRECT_DATE_RANGE_ORACLE";
    conn.execute(&format!(
        "CREATE OR REPLACE TABLE {oracle} AS SELECT * FROM {table} WHERE ID <= 3"
    ));

    let in_scan = PathCheck::Has("AS TIMESTAMP(");
    let broadcast = PathCheck::Has(BROADCAST_JOIN);
    // Exasol 8 brings a CASE whose first branch is a DATE to the DATE.
    let date_first_case = if engine_honors_declared_precision(&mut conn) {
        in_scan
    } else {
        PathCheck::Has("AS DATE)")
    };
    let cases = [
        (
            "SELECT ID FROM {T} WHERE ID <= 3 AND STORED_DATE < TIMESTAMP '2020-01-01 00:00:00'",
            in_scan,
        ),
        (
            "SELECT ID FROM {T} WHERE ID <= 3 AND STORED_TS > STORED_DATE",
            in_scan,
        ),
        (
            "SELECT ID FROM {T} WHERE ID <= 3 AND STORED_DATE BETWEEN STORED_TS AND TIMESTAMP '9999-12-31 23:59:59.999999'",
            in_scan,
        ),
        (
            "SELECT ID FROM {T} WHERE ID <= 3 AND STORED_TS IN (DATE '0001-01-01', STORED_DATE)",
            in_scan,
        ),
        (
            "SELECT ID, CASE WHEN ID > 2 THEN STORED_DATE ELSE STORED_TS END FROM {T} WHERE ID <= 3",
            date_first_case,
        ),
        (
            "SELECT ID, COALESCE(STORED_DATE, STORED_TS), GREATEST(STORED_DATE, STORED_TS), \
             LEAST(STORED_TS, STORED_DATE), NULLIF(STORED_TS, STORED_DATE) FROM {T} WHERE ID <= 3",
            in_scan,
        ),
        (
            "SELECT a.ID, b.ID FROM {T} a JOIN {T} b ON a.STORED_DATE = b.STORED_TS \
             WHERE a.ID <= 3 AND b.ID <= 3",
            broadcast,
        ),
        (
            "SELECT a.ID FROM {T} a JOIN {T} b ON a.ID = b.ID \
             WHERE a.ID <= 3 AND a.STORED_DATE < b.STORED_TS",
            broadcast,
        ),
    ];
    let failures = case_failures(&cases, exa_conn, |conn, (query, path)| {
        native_copy_mismatch(conn, &table, oracle, query, *path, Expect::Rows)
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: A timestamp filter compares at full precision
#[test]
fn a_finer_timestamp_literal_compares_outside_the_nanosecond_range_like_native() {
    setup();
    let mut conn = exa_conn();
    if !engine_honors_declared_precision(&mut conn) {
        return;
    }
    let table = vs_table(VS_DIRECT, "DATE_RANGE");
    create_native_copy(&mut conn, &table, "STORED_TS");

    // STORED_TS holds microseconds at 0001-01-01 and 9999-12-31, and every literal spells more
    // digits, so each case compares a value or a literal outside 1677-09-21 to 2262-04-11.
    let filters = [
        "STORED_TS = TIMESTAMP '9999-12-31 23:59:59.999999999'",
        "STORED_TS < TIMESTAMP '9999-12-31 23:59:59.999999999'",
        "TIMESTAMP '0001-01-01 00:00:00.0000001' > STORED_TS",
        "STORED_TS = TIMESTAMP '2024-01-01 12:00:00.1234565'",
        "STORED_TS <> TIMESTAMP '2024-01-01 12:00:00.1234565'",
        "STORED_TS IN (TIMESTAMP '2024-01-01 12:00:00.1234565', \
         TIMESTAMP '9999-12-31 23:59:59.9999995')",
        "STORED_TS IS NULL OR STORED_TS >= TIMESTAMP '2024-01-01 12:00:00.0000005'",
        "NOT (STORED_TS BETWEEN TIMESTAMP '0001-01-01 00:00:00.0000005' \
         AND TIMESTAMP '9999-12-31 23:59:59.9999995')",
        "COALESCE(STORED_TS, TIMESTAMP '2000-01-01 00:00:00') \
         > TIMESTAMP '2024-01-01 12:00:00.0000005'",
        "GREATEST(STORED_TS, TIMESTAMP '0001-01-01 00:00:00') \
         = TIMESTAMP '9999-12-31 23:59:59.9999991'",
        "NULLIF(STORED_TS, TIMESTAMP '0001-01-01 00:00:00') \
         < TIMESTAMP '9999-12-31 23:59:59.9999995'",
        "CASE WHEN ID > 0 THEN STORED_TS END <= TIMESTAMP '9999-12-31 23:59:59.9999995'",
        "DATE_TRUNC('second', STORED_TS) <> TIMESTAMP '9999-12-31 23:59:59.0000005'",
    ];
    let failures = case_failures(&filters, exa_conn, |conn, filter| {
        native_copy_mismatch(
            conn,
            &table,
            NATIVE_COPY,
            &format!("SELECT ID FROM {{T}} WHERE {filter}"),
            PathCheck::Has("\"filter\":\""),
            Expect::Rows,
        )
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: FLOOR and CEIL over a DECIMAL return native values
#[test]
fn floor_and_ceil_over_a_decimal_match_native() {
    setup();
    let mut conn = exa_conn();
    let table = vs_table(VS_DIRECT, "DECIMAL_ROUNDING");
    create_native_copy(&mut conn, &table, "DCM");

    let cases = [
        (
            "SELECT ID, FLOOR(DCM), CEIL(DCM) FROM {T}",
            PathCheck::Has("floor("),
        ),
        (
            "SELECT ID FROM {T} WHERE CEIL(DCM) = 2",
            PathCheck::Has("ceil("),
        ),
        (
            "SELECT ID FROM {T} WHERE FLOOR(DCM) = -2 OR CEIL(DCM) = -1",
            PathCheck::Has("floor("),
        ),
        (
            "SELECT ID FROM {T} WHERE CEIL(DCM) > 9999999",
            PathCheck::Has("ceil("),
        ),
    ];
    let failures = case_failures(&cases, exa_conn, |conn, (query, path)| {
        native_copy_mismatch(conn, &table, NATIVE_COPY, query, *path, Expect::Rows)
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: TRUNC and ROUND run in the scan only with a whole-number literal digit count
#[test]
fn round_and_trunc_by_digit_count_match_native() {
    setup();
    let mut conn = exa_conn();
    let table = vs_table(VS_DIRECT, "DECIMAL_ROUNDING");
    create_native_copy(&mut conn, &table, "DCM, X, PLACES");

    let mut cases = vec![
        (
            "SELECT ID, ROUND(DCM, 1), ROUND(X, -1), ROUND(ID, -1), ROUND(DCM) FROM {T}".into(),
            PathCheck::Has("round("),
        ),
        (
            "SELECT ID, TRUNC(DCM, -2), TRUNC(X, 1) FROM {T}".into(),
            PathCheck::Has("trunc("),
        ),
        (
            "SELECT MAX(ROUND(DCM, PLACES)) FROM {T}".into(),
            PathCheck::Lacks("round("),
        ),
        (
            "SELECT MAX(TRUNC(X, CAST(PLACES AS INTEGER))) FROM {T}".into(),
            PathCheck::Lacks("trunc("),
        ),
    ];
    for (name, in_scan) in [("ROUND", "round("), ("TRUNC", "trunc(")] {
        let not_in_scan = PathCheck::Lacks(in_scan);
        // Over a DECIMAL, Exasol folds the count 1.5 to 2 before the pushdown.
        cases.push((format!("SELECT ID, {name}(X, 1.5) FROM {{T}}"), not_in_scan));

        let calls: Vec<String> = ["DCM", "X"]
            .iter()
            .flat_map(|value| {
                ["PLACES", "CAST(PLACES AS INTEGER)"]
                    .map(|places| format!("{name}({value}, {places})"))
            })
            .collect();
        // One declined item moves the whole select list, so each call also runs alone below.
        cases.push((
            format!("SELECT ID, {} FROM {{T}}", calls.join(", ")),
            not_in_scan,
        ));
        for call in calls {
            cases.push((
                format!("SELECT ID FROM {{T}} WHERE {call} > 0"),
                not_in_scan,
            ));
            cases.push((
                format!("SELECT {call}, COUNT(*) FROM {{T}} GROUP BY {call}"),
                PathCheck::Wrapper,
            ));
        }
    }
    let mut cases: Vec<_> = cases
        .into_iter()
        .map(|(query, path)| (query, path, Expect::Rows))
        .collect();
    // DataFusion's 10^400 is infinite, which would make each value NULL.
    cases.extend([
        (
            "SELECT ID, ROUND(X, 400) FROM {T}".into(),
            PathCheck::Lacks("round("),
            Expect::Error,
        ),
        (
            "SELECT ID, TRUNC(X, -400) FROM {T}".into(),
            PathCheck::Lacks("trunc("),
            Expect::Error,
        ),
    ]);
    let failures = case_failures(&cases, exa_conn, |conn, (query, path, expect)| {
        native_copy_mismatch(conn, &table, NATIVE_COPY, query, *path, *expect)
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: TRUNC, ROUND, FLOOR, and CEIL over an integer compute exactly in the scan
#[test]
fn rounding_an_integer_matches_native() {
    setup();
    let mut conn = exa_conn();
    let table = vs_table(VS_DIRECT, "DECIMAL_ROUNDING");
    create_native_copy(&mut conn, &table, "BIG, CNT");

    let calls = [
        "TRUNC(BIG)",
        "FLOOR(BIG)",
        "CEIL(BIG)",
        "ROUND(BIG, -1)",
        "ROUND(CNT, -1)",
        "TRUNC(CNT, -1)",
    ];
    let mut cases: Vec<_> = calls
        .iter()
        .map(|call| {
            (
                format!("SELECT {call}, COUNT(*) FROM {{T}} GROUP BY {call}"),
                PathCheck::Split,
            )
        })
        .collect();
    cases.extend([
        // One declined item would move the whole select list, so one marker proves every call.
        (
            format!("SELECT ID, {} FROM {{T}}", calls.join(", ")),
            PathCheck::Has("trunc("),
        ),
        (
            "SELECT ID FROM {T} WHERE TRUNC(BIG) = 1796502611123456789".into(),
            PathCheck::Has("trunc("),
        ),
        (
            "SELECT MAX(ROUND(CNT, -1)) FROM {T}".into(),
            PathCheck::Has("round("),
        ),
        // Each outer call takes the rounded value as an integer.
        (
            "SELECT ID, CAST(TRUNC(BIG) AS VARCHAR(50)), DIV(ROUND(CNT, -1), 3) FROM {T}".into(),
            PathCheck::Has("trunc("),
        ),
    ]);
    let failures = case_failures(&cases, exa_conn, |conn, (query, path)| {
        native_copy_mismatch(conn, &table, NATIVE_COPY, query, *path, Expect::Rows)
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn two_table_join_matches_the_unpushed_answer_in_one_request() {
    setup();
    let mut conn = exa_conn();

    let events_table = vs_table(VS_DIRECT, "EVENTS");
    let labels_table = vs_table(VS_DIRECT, "EVENT_LABELS");

    let events = conn.query_columns(&format!("SELECT EVENT_ID, NAME FROM {events_table}"));
    let labels = conn.query_columns(&format!("SELECT EVENT_ID, LABEL FROM {labels_table}"));
    let names: std::collections::HashMap<i64, String> = events[0]
        .iter()
        .zip(events[1].iter())
        .map(|(id, name)| (parse_int(id), value_to_string(name)))
        .collect();
    let mut expected: Vec<(i64, String, String)> = labels[0]
        .iter()
        .zip(labels[1].iter())
        .map(|(id, label)| {
            let id = parse_int(id);
            let name = names
                .get(&id)
                .unwrap_or_else(|| panic!("EVENT_LABELS EVENT_ID {id} has no matching event"))
                .clone();
            (id, name, value_to_string(label))
        })
        .collect();
    expected.sort();

    let join_sql = format!(
        "SELECT e.EVENT_ID, e.NAME, l.LABEL FROM {events_table} e \
         JOIN {labels_table} l ON e.EVENT_ID = l.EVENT_ID"
    );
    let cols = conn.query_columns(&join_sql);
    let mut actual: Vec<(i64, String, String)> = cols[0]
        .iter()
        .zip(cols[1].iter())
        .zip(cols[2].iter())
        .map(|((id, name), label)| (parse_int(id), value_to_string(name), value_to_string(label)))
        .collect();
    actual.sort();
    assert_eq!(actual, expected);

    let pushed_sql = explain_virtual_sql(&mut conn, &join_sql).to_lowercase();
    assert!(
        pushed_sql.contains("events"),
        "join pushdown request must name EVENTS: {pushed_sql}"
    );
    assert!(
        pushed_sql.contains("event_labels"),
        "join pushdown request must name EVENT_LABELS: {pushed_sql}"
    );
}

const SALES_2026_FILE: &str = "year=2026/month=09/p1.parquet";

fn sorted_int_column(cells: &[Json]) -> Vec<i64> {
    let mut ids: Vec<i64> = cells.iter().map(parse_int).collect();
    ids.sort();
    ids
}

/// Scenario: A key=value directory segment declares a VARCHAR partition column
#[test]
fn hive_segments_declare_varchar_partition_columns_with_decoded_values() {
    setup();
    let mut conn = exa_conn();

    assert_eq!(
        declared_columns(&mut conn, VS_DIRECT, "SALES"),
        ["ID", "AMOUNT", "DISCOUNT", "YEAR", "MONTH"],
        "partition columns must follow the folded Parquet columns"
    );
    for partition_column in ["YEAR", "MONTH"] {
        assert_eq!(
            declared_type(&mut conn, VS_DIRECT, "SALES", partition_column),
            VARCHAR_JSON
        );
    }

    let cols = conn.query_columns(&format!(
        "SELECT ID, \"YEAR\", \"MONTH\" FROM {} ORDER BY ID",
        vs_table(VS_DIRECT, "SALES")
    ));
    let rows: Vec<(i64, Option<String>, Option<String>)> = (0..cols[0].len())
        .map(|row| {
            (
                parse_int(&cols[0][row]),
                nullable_text(&cols[1][row]),
                nullable_text(&cols[2][row]),
            )
        })
        .collect();
    let some = |value: &str| Some(value.to_string());
    assert_eq!(
        rows,
        vec![
            (1, some("2026"), some("09")),
            (2, some("2026"), some("09")),
            (3, some("2025"), None),
            (4, some("2024"), some("01")),
        ],
        "each row must carry its own file's partition values"
    );

    assert_eq!(
        declared_type(&mut conn, VS_DIRECT, "ENCODED", "REGION"),
        VARCHAR_JSON
    );
    let regions: Vec<String> = string_column(
        &mut conn,
        &format!("SELECT REGION FROM {}", vs_table(VS_DIRECT, "ENCODED")),
    );
    assert_eq!(regions, ["a/b"], "a partition value must percent-decode");
}

/// Scenario: A table's partition columns are the union of its files' keys
#[test]
fn mixed_layout_unions_partition_keys_and_nulls_the_missing_key() {
    setup();
    let mut conn = exa_conn();

    assert_eq!(
        declared_columns(&mut conn, VS_DIRECT, "MIXED"),
        ["ID", "YEAR"]
    );
    let cols = conn.query_columns(&format!(
        "SELECT ID, \"YEAR\" FROM {} ORDER BY ID",
        vs_table(VS_DIRECT, "MIXED")
    ));
    let rows: Vec<(i64, Option<String>)> = (0..cols[0].len())
        .map(|row| (parse_int(&cols[0][row]), nullable_text(&cols[1][row])))
        .collect();
    assert_eq!(
        rows,
        vec![(1, None), (2, Some("2026".to_string()))],
        "the file lacking the year= segment must read NULL for YEAR"
    );

    assert_eq!(
        declared_columns(&mut conn, VS_DIRECT_NARROW, "MIXED"),
        ["ID"],
        "MERGE_SCHEMA = 'FALSE' must declare the sampled file's keys alone"
    );
    let narrow = conn.query_columns(&format!(
        "SELECT ID FROM {}",
        vs_table(VS_DIRECT_NARROW, "MIXED")
    ));
    assert_eq!(
        sorted_int_column(&narrow[0]),
        [1, 2],
        "an ignored key must neither fail the query nor drop a row"
    );
}

/// Scenario: The logged partition value wins over a physically present partition column
#[test]
fn partition_key_colliding_with_a_parquet_column_overrides_it() {
    setup();
    let mut conn = exa_conn();

    assert_eq!(
        declared_columns(&mut conn, VS_DIRECT, "COLLISION_OVERRIDE"),
        ["ID", "K"],
        "K must be declared exactly once, as the partition column"
    );
    assert_eq!(
        declared_type(&mut conn, VS_DIRECT, "COLLISION_OVERRIDE", "K"),
        VARCHAR_JSON
    );
    let values: Vec<String> = string_column(
        &mut conn,
        &format!(
            "SELECT K FROM {}",
            vs_table(VS_DIRECT, "COLLISION_OVERRIDE")
        ),
    );
    assert_eq!(
        values,
        ["1"],
        "K must read the k=1 directory value, never the stored 99"
    );

    let stored = conn.query_columns(&format!(
        "SELECT K FROM {}",
        vs_table(VS_HIVE_OFF, "COLLISION_OVERRIDE")
    ));
    assert_eq!(
        sorted_int_column(&stored[0]),
        [99],
        "with hive partitioning off, K must read the file's own stored value"
    );
}

#[test]
fn partition_key_collision_with_a_missing_segment_fails_the_refresh() {
    setup();
    let mut conn = exa_conn();

    let resp = try_create_direct_vs(
        &mut conn,
        VS_COLLISION_MISSING,
        CONN_COLLISION_MISSING,
        BASE_COLLISION_MISSING,
    );
    let msg = error_text(
        &resp,
        "CREATE over a partition key collision with a missing segment",
    );
    assert_mentions(
        &msg,
        &[
            "column 'K'",
            "partition key 'k='",
            "collision_missing_segment/p2.parquet",
        ],
    );
    assert!(
        !msg.contains("lhadminsecret123"),
        "error must not leak credential values: {msg}"
    );

    create_virtual_schema_with_password(
        &mut conn,
        &direct_vs(VS_COLLISION_MISSING_HIVE_OFF, CONN_COLLISION_MISSING)
            .with_hive_partitioning("FALSE"),
        BASE_COLLISION_MISSING,
        &direct_storage_password(),
    );
    assert_eq!(
        served_tables(&mut conn, VS_COLLISION_MISSING_HIVE_OFF),
        ["COLLISION_MISSING_SEGMENT"]
    );
    let stored = conn.query_columns(&format!(
        "SELECT K FROM {}",
        vs_table(VS_COLLISION_MISSING_HIVE_OFF, "COLLISION_MISSING_SEGMENT")
    ));
    assert_eq!(
        sorted_int_column(&stored[0]),
        [42, 99],
        "with hive partitioning off, every file must read its own stored K"
    );
}

#[test]
fn hive_partitioning_false_declares_no_partition_columns() {
    setup();
    let mut conn = exa_conn();

    let expected: [(&str, &[&str]); 4] = [
        ("SALES", &["ID", "AMOUNT", "DISCOUNT"]),
        ("ENCODED", &["ID"]),
        ("MIXED", &["ID"]),
        ("REGIONS", &["ID", "TS"]),
    ];
    for (table, columns) in expected {
        assert_eq!(
            declared_columns(&mut conn, VS_HIVE_OFF, table),
            columns,
            "{table} must declare no partition column"
        );
    }
    let count = conn.query_columns(&format!(
        "SELECT COUNT(*) FROM {}",
        vs_table(VS_HIVE_OFF, "SALES")
    ));
    assert_eq!(parse_int(&count[0][0]), 4, "no SALES file may be pruned");
}

#[test]
fn partition_filter_prunes_the_resolved_file_list() {
    setup();
    let mut conn = exa_conn();

    for predicate in ["\"YEAR\" = '2026'", "\"YEAR\" > '2025'"] {
        let sql = format!(
            "SELECT ID FROM {} WHERE {predicate}",
            vs_table(VS_DIRECT, "SALES")
        );
        let pushed = explain_virtual_sql(&mut conn, &sql);
        assert!(
            pushed.contains(SALES_2026_FILE),
            "{predicate}: the pushed scan must name the year=2026 file: {pushed}"
        );
        for pruned in ["year=2025/", "year=2024/"] {
            assert!(
                !pushed.contains(pruned),
                "{predicate}: the pushed scan must not name a {pruned} file: {pushed}"
            );
        }

        let rows = conn.query_columns(&sql);
        assert_eq!(sorted_int_column(&rows[0]), [1, 2], "{predicate}");
    }
}

#[test]
fn a_column_only_pruned_files_carry_reads_null() {
    setup();
    let mut conn = exa_conn();

    let sql = format!(
        "SELECT ID, DISCOUNT FROM {} WHERE \"YEAR\" = '2025'",
        vs_table(VS_DIRECT, "SALES")
    );
    let pushed = explain_virtual_sql(&mut conn, &sql);
    assert!(
        pushed.contains("year=2025/") && !pushed.contains("year=2026/"),
        "the scan must keep only the DISCOUNT-less year=2025 file: {pushed}"
    );

    let cols = conn.query_columns(&sql);
    assert_eq!(sorted_int_column(&cols[0]), [3]);
    assert!(
        cols[1][0].is_null(),
        "DISCOUNT must read NULL from a file lacking it"
    );
}

fn natively_selected_regions(conn: &mut ExaConn, predicate: &str) -> BTreeSet<String> {
    let values = REGION_VALUES
        .iter()
        .map(|region| format!("SELECT CAST('{region}' AS VARCHAR(2000000)) AS R"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    string_column(conn, &format!("SELECT R FROM ({values}) WHERE {predicate}"))
}

fn regions_named_by(pushed_sql: &str) -> BTreeSet<String> {
    pushed_sql
        .split("region=")
        .skip(1)
        .filter_map(|rest| rest.split_once("/p.parquet"))
        .map(|(encoded, _)| {
            percent_encoding::percent_decode_str(encoded)
                .decode_utf8()
                .unwrap_or_else(|e| panic!("REGIONS path segment {encoded} is not UTF-8: {e}"))
                .into_owned()
        })
        .collect()
}

fn returned_regions(conn: &mut ExaConn, predicate: &str) -> BTreeSet<String> {
    string_column(
        conn,
        &format!(
            "SELECT REGION FROM {} WHERE {predicate}",
            vs_table(VS_DIRECT, "REGIONS")
        ),
    )
}

#[test]
fn range_pruning_matches_exasols_native_varchar_ordering() {
    setup();
    let mut conn = exa_conn();

    let templates = [
        "{column} > 'Z'",
        "{column} < 'z'",
        "{column} BETWEEN 'B' AND 'a'",
    ];
    let natives: Vec<BTreeSet<String>> = templates
        .iter()
        .map(|template| natively_selected_regions(&mut conn, &template.replace("{column}", "R")))
        .collect();
    for (template, native) in templates.iter().zip(&natives) {
        let predicate = template.replace("{column}", "REGION");

        let pushed = explain_virtual_sql(
            &mut conn,
            &format!(
                "SELECT ID FROM {} WHERE {predicate}",
                vs_table(VS_DIRECT, "REGIONS")
            ),
        );
        assert_eq!(
            &regions_named_by(&pushed),
            native,
            "{predicate}: the pushed scan's files must match Exasol's native selection: {pushed}"
        );
        assert_eq!(
            &returned_regions(&mut conn, &predicate),
            native,
            "{predicate}: the returned rows must match Exasol's native selection"
        );
    }

    let native = &natives[0];
    let predicate = "REGION > 'Z' AND SECOND(TS, 3) > 1";
    let pushed = explain_virtual_sql(
        &mut conn,
        &format!(
            "SELECT ID FROM {} WHERE {predicate}",
            vs_table(VS_DIRECT, "REGIONS")
        ),
    );
    assert_eq!(
        &regions_named_by(&pushed),
        native,
        "{predicate}: pruning must still run on the REGION conjunct: {pushed}"
    );
    assert_eq!(
        &returned_regions(&mut conn, predicate),
        native,
        "{predicate}: the declined conjunct holds on every row, so the row set must not change"
    );
}

#[test]
fn zero_matching_files_prune_to_zero_rows_without_error() {
    setup();
    let mut conn = exa_conn();

    let sql = format!(
        "SELECT ID FROM {} WHERE \"YEAR\" = '2099'",
        vs_table(VS_DIRECT, "SALES")
    );
    let pushed = explain_virtual_sql(&mut conn, &sql);
    assert!(
        !pushed.contains("year="),
        "the pushed scan must name no SALES file: {pushed}"
    );

    assert_eq!(
        conn.query_row_count(&sql),
        0,
        "a query keeping no file must return zero rows"
    );
}

const BASE_NOTES: &str = "s3://warehouse/direct_column_notes/";
const BASE_DRIFT: &str = "s3://warehouse/direct_source_drift/";
const BASE_TWO_SPELLINGS: &str = "s3://warehouse/direct_two_spellings/";
const BASE_SPELLING_DRIFT: &str = "s3://warehouse/direct_spelling_drift/";
const BASE_KEY_CASE: &str = "s3://warehouse/direct_key_case/";
const BASE_OVER_LIMIT: &str = "s3://warehouse/direct_over_limit/";
const BASE_REFUSED_FIRST: &str = "s3://warehouse/direct_refused_first/";

const VS_NOTES: &str = "DIRECT_COLUMN_NOTES_VS";
const VS_DRIFT: &str = "DIRECT_SOURCE_DRIFT_VS";
const VS_TWO_SPELLINGS: &str = "DIRECT_TWO_SPELLINGS_VS";
const VS_SPELLING_DRIFT: &str = "DIRECT_SPELLING_DRIFT_VS";
const VS_KEY_CASE: &str = "DIRECT_KEY_CASE_VS";
const VS_OVER_LIMIT: &str = "DIRECT_OVER_LIMIT_VS";
const VS_REFUSED_FIRST: &str = "DIRECT_REFUSED_FIRST_VS";
const VS_REFUSED_FIRST_LOW: &str = "DIRECT_REFUSED_FIRST_LOW_VS";
const REFUSED_FIRST_ORACLE: &str = "DIRECT_REFUSED_FIRST_ORACLE";

const CONN_NOTES: &str = "DIRECT_STORAGE_COLUMN_NOTES_CREDS";
const CONN_REFUSED_FIRST: &str = "DIRECT_STORAGE_REFUSED_FIRST_CREDS";
const CONN_REFUSED_FIRST_LOW: &str = "DIRECT_STORAGE_REFUSED_FIRST_LOW_CREDS";

/// Scenario: Every declared column carries its source shape in its adapterNotes
#[test]
fn direct_storage_columns_persist_source_notes() {
    setup();
    let mut conn = exa_conn();

    let notes = column_adapter_notes(&mut conn, VS_DIRECT, "SALES");
    let shapes: Vec<(&str, &str, &str)> = notes
        .iter()
        .map(|(column, note)| {
            let source = &note["sourceType"];
            (
                column.as_str(),
                source["name"].as_str().unwrap_or(""),
                source["arrow_type"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert_eq!(
        shapes,
        vec![
            ("AMOUNT", "AMOUNT", "float64"),
            ("DISCOUNT", "DISCOUNT", "float64"),
            ("ID", "ID", "int64"),
            ("MONTH", "month", "utf8"),
            ("YEAR", "year", "utf8"),
        ],
        "each note keeps the source's own spelling and Arrow tag: {notes:?}"
    );
    assert_notes_well_formed(&notes, &direct_storage_password().secret_key);

    let complex = column_adapter_notes(&mut conn, VS_DIRECT, "COMPLEX");
    assert!(
        complex
            .iter()
            .any(|(_, note)| note["sourceType"]["nested"].is_object()),
        "a nested column's note carries its member descriptor: {complex:?}"
    );
}

/// Scenario: A partition column's note carries its position among the partition columns
#[test]
fn partition_column_notes_carry_their_position() {
    setup();
    let mut conn = exa_conn();

    let notes = column_adapter_notes(&mut conn, VS_DIRECT, "SALES");
    assert_eq!(
        partition_positions(&notes),
        [
            ("AMOUNT", None),
            ("DISCOUNT", None),
            ("ID", None),
            ("MONTH", Some(1)),
            ("YEAR", Some(0)),
        ]
    );
}

/// Scenario: A refused column's note records its refusal and the column stays declared
#[test]
fn direct_storage_refused_column_note_records_the_refusal() {
    setup();
    let mut conn = exa_conn();

    assert_refused_column(
        &mut conn,
        VS_DIRECT,
        "ANNOTATED_TYPES",
        "C_STRUCT_ENUM",
        &["'c_struct_enum.k'", "type 'enum'"],
    );
    let ids = conn.query_columns(&format!(
        "SELECT ID FROM {}",
        vs_table(VS_DIRECT, "ANNOTATED_TYPES")
    ));
    assert_eq!(ids[0].len(), ALL_TYPES_IDS.len(), "SELECT ID must succeed");
}

/// A refused column first, so the fan-out of an aggregation that reads no column cannot fall
/// back to the first declared column.
fn refused_first_bytes() -> Bytes {
    encode_parquet_message(
        "message refused_first {
            OPTIONAL GROUP c_struct_enum {
                OPTIONAL BYTE_ARRAY k (ENUM);
            }
            REQUIRED INT64 id;
            REQUIRED INT64 x;
        }",
        |row_group| {
            write_parquet_column::<_, ByteArrayType>(
                row_group,
                &vec![ByteArray::from("blue"); 4],
                Some(&[2; 4]),
            );
            write_parquet_column::<_, Int64Type>(row_group, &[1, 2, 3, 4], None);
            write_parquet_column::<_, Int64Type>(row_group, &[10, 20, 30, 40], None);
        },
    )
}

static REFUSED_FIRST_SETUP: OnceLock<()> = OnceLock::new();

/// `FACT (C_STRUCT_ENUM, ID, X, PART)` in one partition, its first column refused, and `DIMS
/// (DIM_ID, C_STRUCT_ENUM)`, all readable, under a broadcasting and a non-broadcasting schema.
fn refused_first_setup() -> ExaConn {
    setup();
    let mut conn = exa_conn();
    REFUSED_FIRST_SETUP.get_or_init(|| {
        delete_fixture_prefix(BASE_REFUSED_FIRST);
        put_fixture_object(
            &format!("{BASE_REFUSED_FIRST}fact/part=1/f.parquet"),
            refused_first_bytes(),
        );
        for id in 1..=3 {
            write_parquet_fixture(
                &format!("{BASE_REFUSED_FIRST}dims/d{id}.parquet"),
                shared_name_dimension_batch(id),
            );
        }
        create_direct_vs(
            &mut conn,
            VS_REFUSED_FIRST,
            CONN_REFUSED_FIRST,
            BASE_REFUSED_FIRST,
        );
        let notes = column_adapter_notes(&mut conn, VS_REFUSED_FIRST, "FACT");
        assert!(
            note_of(&notes, "C_STRUCT_ENUM").get("refused").is_some(),
            "FACT's first column must be refused for these tests to discriminate: {notes:?}"
        );
        create_virtual_schema_with_password(
            &mut conn,
            &direct_vs(VS_REFUSED_FIRST_LOW, CONN_REFUSED_FIRST_LOW)
                .with_join_broadcast_max_bytes("1"),
            BASE_REFUSED_FIRST,
            &direct_storage_password(),
        );
        for statement in [
            format!("CREATE SCHEMA IF NOT EXISTS {REFUSED_FIRST_ORACLE}"),
            format!(
                "CREATE OR REPLACE TABLE {REFUSED_FIRST_ORACLE}.FACT \
                 (ID DECIMAL(20,0), X DECIMAL(20,0), PART VARCHAR(2000000))"
            ),
            format!(
                "INSERT INTO {REFUSED_FIRST_ORACLE}.FACT VALUES \
                 (1, 10, '1'), (2, 20, '1'), (3, 30, '1'), (4, 40, '1')"
            ),
            format!(
                "CREATE OR REPLACE TABLE {REFUSED_FIRST_ORACLE}.DIMS \
                 (DIM_ID DECIMAL(20,0), C_STRUCT_ENUM VARCHAR(2000000))"
            ),
            format!(
                "INSERT INTO {REFUSED_FIRST_ORACLE}.DIMS VALUES (1, 'd1'), (2, 'd2'), (3, 'd3')"
            ),
        ] {
            conn.execute(&statement);
        }
    });
    conn
}

/// Scenario: A splittable aggregation over a broadcast-eligible join is aggregated in the shards
/// Scenario: A request that reads no column never emits a refused column
#[test]
fn no_route_emits_a_refused_column_the_request_does_not_name() {
    refused_first_setup();
    const JOIN: &str = "{T}.FACT a JOIN {T}.DIMS b ON a.ID = b.DIM_ID";
    // The scan declines a CAST of a DECIMAL to text, so Exasol applies it in the wrapper.
    const DECLINED: &str = "CAST(X AS VARCHAR(10)) <> '20'";
    // Every file lies in the partition `part=1`, so the filter prunes every file.
    const PRUNED: &str = "PART = '99'";
    let row_scan = PathCheck::Lacks(r#"AS "LHS_T0""#);
    let broadcast = PathCheck::Has(BROADCAST_JOIN);
    let no_scan = PathCheck::Lacks(SCAN_SCRIPT_NAME);
    let cases = [
        (
            VS_REFUSED_FIRST,
            "SELECT ID FROM {T}.FACT WHERE X >= 20".to_string(),
            row_scan,
        ),
        // Exasol keeps a COUNT(*) over a RANDOM() filter itself and sends an empty select list.
        (
            VS_REFUSED_FIRST,
            "SELECT COUNT(*) FROM {T}.FACT WHERE RANDOM() >= 0".to_string(),
            row_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*) FROM {{T}}.FACT WHERE {DECLINED} AND RANDOM() >= 0"),
            PathCheck::Wrapper,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT COUNT(*) FROM {T}.FACT WHERE EXISTS (SELECT 1 FROM DUAL)".to_string(),
            row_scan,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT COUNT(*) FROM {T}.FACT, DUAL".to_string(),
            row_scan,
        ),
        // Exasol strips the aggregates of a subquery whose columns the outer query ignores.
        (
            VS_REFUSED_FIRST,
            "SELECT COUNT(*) FROM (SELECT SUM(X) FROM {T}.FACT)".to_string(),
            PathCheck::Wrapper,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT COUNT(*) FROM (SELECT COUNT(DISTINCT ID), COUNT(DISTINCT X) FROM {T}.FACT)"
                .to_string(),
            PathCheck::Wrapper,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT ID FROM {{T}}.FACT WHERE {DECLINED}"),
            PathCheck::Wrapper,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT ID FROM {T}.FACT ORDER BY X * -1 LIMIT 2".to_string(),
            row_scan,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT X, COUNT(*) FROM {T}.FACT GROUP BY X".to_string(),
            PathCheck::Split,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT X, COUNT(DISTINCT ID) FROM {T}.FACT GROUP BY X".to_string(),
            PathCheck::Wrapper,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT SUM(X), COUNT(*) FROM {T}.FACT".to_string(),
            PathCheck::Split,
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT COUNT(DISTINCT X) FROM {T}.FACT".to_string(),
            PathCheck::Has(r#"COUNT(DISTINCT "V")"#),
        ),
        (
            VS_REFUSED_FIRST,
            "SELECT COUNT(DISTINCT ID), COUNT(DISTINCT X) FROM {T}.FACT".to_string(),
            PathCheck::Wrapper,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT a.X, b.DIM_ID FROM {JOIN}"),
            broadcast,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*) FROM {JOIN} WHERE RANDOM() >= 0"),
            broadcast,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*) FROM {JOIN}"),
            broadcast,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*) FROM {JOIN} WHERE a.X >= 20"),
            broadcast,
        ),
        // DIMS declares a readable column under the name FACT's reader refuses.
        (
            VS_REFUSED_FIRST,
            format!("SELECT b.C_STRUCT_ENUM, a.X FROM {JOIN}"),
            broadcast,
        ),
        (
            VS_REFUSED_FIRST_LOW,
            format!("SELECT b.C_STRUCT_ENUM, a.X FROM {JOIN}"),
            PathCheck::NScan(2),
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT b.C_STRUCT_ENUM FROM {JOIN} WHERE a.{PRUNED}"),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*), SUM(a.X) FROM {JOIN} WHERE a.X >= 20"),
            broadcast,
        ),
        (
            VS_REFUSED_FIRST_LOW,
            format!("SELECT a.X, b.DIM_ID FROM {JOIN}"),
            PathCheck::NScan(2),
        ),
        (
            VS_REFUSED_FIRST_LOW,
            format!("SELECT COUNT(*) FROM {JOIN} WHERE RANDOM() >= 0"),
            PathCheck::NScan(2),
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT ID FROM {{T}}.FACT WHERE {PRUNED}"),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*) FROM {{T}}.FACT WHERE {PRUNED} AND RANDOM() >= 0"),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!(
                "SELECT COUNT(*) FROM {{T}}.FACT WHERE {PRUNED} AND {DECLINED} AND RANDOM() >= 0"
            ),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT SUM(X), COUNT(*) FROM {{T}}.FACT WHERE {PRUNED}"),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT X, COUNT(*) FROM {{T}}.FACT WHERE {PRUNED} GROUP BY X"),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(DISTINCT ID), COUNT(DISTINCT X) FROM {{T}}.FACT WHERE {PRUNED}"),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*) FROM {JOIN} WHERE a.{PRUNED} AND RANDOM() >= 0"),
            no_scan,
        ),
        (
            VS_REFUSED_FIRST,
            format!("SELECT COUNT(*), SUM(a.X) FROM {JOIN} WHERE a.{PRUNED}"),
            no_scan,
        ),
    ];
    let failures = case_failures(&cases, exa_conn, |conn, (vs, query, path)| {
        native_copy_mismatch(conn, vs, REFUSED_FIRST_ORACLE, query, *path, Expect::Rows)
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: A refused column refuses only the requests that read or emit it
#[test]
fn every_route_refuses_a_request_that_names_or_emits_a_refused_column() {
    let mut conn = refused_first_setup();
    let fact = vs_table(VS_REFUSED_FIRST, "FACT");
    let join = |vs: &str| {
        format!(
            "{} a JOIN {} b ON a.ID = b.DIM_ID",
            vs_table(vs, "FACT"),
            vs_table(vs, "DIMS")
        )
    };
    for sql in [
        format!("SELECT * FROM {fact}"),
        format!("SELECT C_STRUCT_ENUM FROM {fact}"),
        format!("SELECT ID FROM {fact} WHERE C_STRUCT_ENUM IS NOT NULL"),
        format!("SELECT ID FROM {fact} WHERE CAST(C_STRUCT_ENUM AS VARCHAR(10)) <> 'a'"),
        format!("SELECT ID FROM {fact} ORDER BY C_STRUCT_ENUM"),
        format!("SELECT COUNT(C_STRUCT_ENUM) FROM {fact}"),
        format!("SELECT C_STRUCT_ENUM, COUNT(*) FROM {fact} GROUP BY C_STRUCT_ENUM"),
        format!("SELECT COUNT(DISTINCT C_STRUCT_ENUM) FROM {fact}"),
        format!(
            "SELECT COUNT(*) FROM {} WHERE a.C_STRUCT_ENUM IS NOT NULL",
            join(VS_REFUSED_FIRST)
        ),
        format!(
            "SELECT a.C_STRUCT_ENUM, b.DIM_ID FROM {}",
            join(VS_REFUSED_FIRST_LOW)
        ),
        format!("SELECT * FROM {}", join(VS_REFUSED_FIRST)),
        format!("SELECT * FROM {}", join(VS_REFUSED_FIRST_LOW)),
        format!("SELECT * FROM {fact} WHERE PART = '99'"),
        format!("SELECT COUNT(C_STRUCT_ENUM) FROM {fact} WHERE PART = '99'"),
        format!(
            "SELECT a.C_STRUCT_ENUM FROM {} WHERE a.PART = '99'",
            join(VS_REFUSED_FIRST)
        ),
    ] {
        assert_query_fails(&mut conn, &sql, &["'c_struct_enum.k'", "type 'enum'"]);
    }
}

/// [`dimension_batch`] beside a text column named like the column `FACT`'s reader refuses.
fn shared_name_dimension_batch(id: i64) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("DIM_ID", DataType::Int64, false),
            Field::new("C_STRUCT_ENUM", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringArray::from(vec![format!("d{id}")])),
        ],
    )
    .expect("dimension batch construction is infallible")
}

fn dimension_batch(id: i64) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "DIM_ID",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![id]))],
    )
    .expect("dimension batch construction is infallible")
}

/// Scenario: A direct-storage pushdown plans without reading a footer
/// Scenario: Pushdown takes the declared schema from the column notes for every kind
#[test]
fn pushdown_plans_from_column_notes_without_reading_a_footer() {
    setup();
    let mut conn = exa_conn();
    let kept_2025 = format!("{BASE_NOTES}sales/year=2025/p1.parquet");
    let pruned_2026 = format!("{BASE_NOTES}sales/year=2026/p2.parquet");
    write_parquet_fixture(&kept_2025, sales_batch(&[3]));
    write_parquet_fixture(&pruned_2026, discounted_sales_batch(&[1, 2]));
    write_parquet_fixture(&format!("{BASE_NOTES}dims/d.parquet"), dimension_batch(3));
    create_direct_vs(&mut conn, VS_NOTES, CONN_NOTES, BASE_NOTES);

    let sql = format!(
        "SELECT ID, DISCOUNT FROM {} WHERE \"YEAR\" = '2025'",
        vs_table(VS_NOTES, "SALES")
    );
    let cols = conn.query_columns(&sql);
    assert_eq!(sorted_int_column(&cols[0]), [3]);
    assert!(
        cols[1][0].is_null(),
        "DISCOUNT, carried only by the pruned file, still resolves and reads NULL"
    );

    let join = format!(
        "SELECT s.ID, d.DIM_ID FROM {t} s JOIN {u} d ON s.ID = d.DIM_ID",
        t = vs_table(VS_NOTES, "SALES"),
        u = vs_table(VS_NOTES, "DIMS")
    );
    let pushed_join = explain_virtual_sql(&mut conn, &join);
    assert!(
        pushed_join.contains("year=2025/p1.parquet") && pushed_join.contains("d.parquet"),
        "a join plans both legs from their column notes: {pushed_join}"
    );
    let joined = conn.query_columns(&join);
    assert_eq!(sorted_int_column(&joined[1]), [3]);

    for uri in [&kept_2025, &pruned_2026] {
        put_fixture_object(uri, Bytes::from_static(b"not a parquet file"));
    }
    let pushed = explain_virtual_sql(&mut conn, &sql);
    assert!(
        pushed.contains("year=2025/p1.parquet") && !pushed.contains("year=2026/"),
        "planning lists and prunes without reading the now-unreadable footers: {pushed}"
    );
    // The scan UDF, not the planner, is the first to read the footer.
    assert_query_fails(&mut conn, &sql, &["scan failed", "Corrupt footer"]);
}

fn drift_batch(id: i64, n: ArrayRef, extra: Option<i32>) -> RecordBatch {
    let mut fields = vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("N", n.data_type().clone(), true),
    ];
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![id])), n];
    if let Some(extra) = extra {
        fields.push(Field::new("EXTRA", DataType::Int32, true));
        columns.push(Arc::new(Int32Array::from(vec![extra])));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .expect("drift batch construction is infallible")
}

/// Scenario: A source change after the last REFRESH plans against the declaration
#[test]
fn source_change_after_refresh_plans_against_the_declaration() {
    setup();
    let mut conn = exa_conn();
    let drifted = format!("{BASE_DRIFT}drift/p2.parquet");
    delete_fixture_object(&drifted);
    write_parquet_fixture(
        &format!("{BASE_DRIFT}drift/p1.parquet"),
        drift_batch(1, Arc::new(Int32Array::from(vec![7])), None),
    );
    create_direct_vs(&mut conn, VS_DRIFT, CONN_NOTES, BASE_DRIFT);
    let narrow = declared_type(&mut conn, VS_DRIFT, "DRIFT", "N");

    write_parquet_fixture(
        &drifted,
        drift_batch(2, Arc::new(Int64Array::from(vec![5_000_000_000])), Some(9)),
    );
    let table = vs_table(VS_DRIFT, "DRIFT");
    assert_eq!(declared_columns(&mut conn, VS_DRIFT, "DRIFT"), ["ID", "N"]);
    let ids = conn.query_columns(&format!("SELECT ID FROM {table}"));
    assert_eq!(
        sorted_int_column(&ids[0]),
        [1, 2],
        "a query reading only columns the files agree on succeeds"
    );
    assert_query_fails(
        &mut conn,
        &format!("SELECT N FROM {table}"),
        &["'N'", "Int64", "Int32", &format!("{BASE_DRIFT}drift")],
    );

    conn.execute(&format!("ALTER VIRTUAL SCHEMA {VS_DRIFT} REFRESH"));
    assert_eq!(
        declared_columns(&mut conn, VS_DRIFT, "DRIFT"),
        ["ID", "N", "EXTRA"]
    );
    assert_ne!(
        declared_type(&mut conn, VS_DRIFT, "DRIFT", "N"),
        narrow,
        "the refreshed N declares the wider type"
    );
    let notes = column_adapter_notes(&mut conn, VS_DRIFT, "DRIFT");
    assert_eq!(note_of(&notes, "N")["sourceType"]["arrow_type"], "int64");
    assert_eq!(
        note_of(&notes, "EXTRA")["sourceType"]["arrow_type"],
        "int32"
    );
    let rows = conn.query_columns(&format!("SELECT N, EXTRA FROM {table} ORDER BY ID"));
    assert_eq!(
        rows[0].iter().map(parse_int).collect::<Vec<_>>(),
        [7, 5_000_000_000]
    );
    assert!(
        rows[1][0].is_null(),
        "EXTRA reads NULL from the file lacking it"
    );
    assert_eq!(parse_int(&rows[1][1]), 9);
}

/// Scenario: Two spellings of one partition key fail the refresh and the query
#[test]
fn two_spellings_of_one_partition_key_fail_refresh_and_query() {
    setup();
    let mut conn = exa_conn();

    write_parquet_fixture(
        &format!("{BASE_TWO_SPELLINGS}calendar/Year=2026/p.parquet"),
        discovery_id_batch(1),
    );
    write_parquet_fixture(
        &format!("{BASE_TWO_SPELLINGS}calendar/year=2025/p.parquet"),
        discovery_id_batch(2),
    );
    for merge_schema in ["TRUE", "FALSE"] {
        let resp = try_create_virtual_schema_with_password(
            &mut conn,
            &direct_vs(VS_TWO_SPELLINGS, CONN_NOTES).with_merge_schema(merge_schema),
            BASE_TWO_SPELLINGS,
            &direct_storage_password(),
        );
        let msg = error_text(&resp, &format!("CREATE with MERGE_SCHEMA = {merge_schema}"));
        assert_mentions(
            &msg,
            &[
                "'Year'",
                "'year'",
                "Year=2026/p.parquet",
                "year=2025/p.parquet",
            ],
        );
        assert!(
            !msg.contains(&direct_storage_password().secret_key),
            "error must not leak credential values: {msg}"
        );
    }

    let late = format!("{BASE_SPELLING_DRIFT}ledger/YEAR=2027/p.parquet");
    delete_fixture_object(&late);
    write_parquet_fixture(
        &format!("{BASE_SPELLING_DRIFT}ledger/year=2025/p.parquet"),
        discovery_id_batch(1),
    );
    create_direct_vs(
        &mut conn,
        VS_SPELLING_DRIFT,
        CONN_NOTES,
        BASE_SPELLING_DRIFT,
    );
    write_parquet_fixture(&late, discovery_id_batch(2));
    let table = vs_table(VS_SPELLING_DRIFT, "LEDGER");
    let query = conn.try_execute(&format!("SELECT COUNT(*) FROM {table}"));
    let refresh = conn.try_execute(&format!("ALTER VIRTUAL SCHEMA {VS_SPELLING_DRIFT} REFRESH"));
    delete_fixture_object(&late);
    for (what, resp) in [("the COUNT query", &query), ("the REFRESH", &refresh)] {
        assert_mentions(
            &error_text(resp, what),
            &[
                "'year'",
                "'YEAR'",
                "year=2025/p.parquet",
                "YEAR=2027/p.parquet",
            ],
        );
    }
}

/// Scenario: A partition key matches its declared column across letter case
#[test]
fn partition_key_matches_its_declared_column_across_letter_case() {
    setup();
    let mut conn = exa_conn();
    let years = [("2026", 1), ("2025", 2)];
    let uri = |key: &str, year: &str| format!("{BASE_KEY_CASE}ledger/{key}={year}/p.parquet");
    for (year, id) in years {
        delete_fixture_object(&uri("YEAR", year));
        write_parquet_fixture(&uri("year", year), discovery_id_batch(id));
    }
    create_direct_vs(&mut conn, VS_KEY_CASE, CONN_NOTES, BASE_KEY_CASE);
    let sql = format!(
        "SELECT ID, \"YEAR\" FROM {} WHERE \"YEAR\" = '2026'",
        vs_table(VS_KEY_CASE, "LEDGER")
    );
    let rows_of = |conn: &mut ExaConn| {
        let cols = conn.query_columns(&sql);
        (0..cols[0].len())
            .map(|row| (parse_int(&cols[0][row]), nullable_text(&cols[1][row])))
            .collect::<Vec<_>>()
    };
    let before = rows_of(&mut conn);
    assert_eq!(before, vec![(1, Some("2026".to_string()))]);

    for (year, id) in years {
        write_parquet_fixture(&uri("YEAR", year), discovery_id_batch(id));
        delete_fixture_object(&uri("year", year));
    }
    let after = rows_of(&mut conn);
    let pushed = explain_virtual_sql(&mut conn, &sql);
    for (year, _) in years {
        delete_fixture_object(&uri("YEAR", year));
    }
    assert_eq!(after, before, "the rewrite must not change the rows");
    assert!(
        pushed.contains("YEAR=2026/") && !pushed.contains("YEAR=2025/"),
        "the filter prunes by the YEAR= segment value: {pushed}"
    );
}

fn over_limit_struct_batch() -> RecordBatch {
    const MEMBERS: usize = 6_000;
    const MEMBER_NAME_CHARS: usize = 400;
    const INDEX_DIGITS: usize = 5;
    let members: Vec<Field> = (0..MEMBERS)
        .map(|index| {
            let name = format!(
                "{index:0INDEX_DIGITS$}{}",
                "m".repeat(MEMBER_NAME_CHARS - INDEX_DIGITS)
            );
            Field::new(name, DataType::Int32, true)
        })
        .collect();
    let values: Vec<ArrayRef> = (0..MEMBERS)
        .map(|_| Arc::new(Int32Array::from(vec![1])) as ArrayRef)
        .collect();
    let payload = StructArray::new(Fields::from(members), values, None);
    let schema = Schema::new(vec![Field::new(
        "PAYLOAD",
        payload.data_type().clone(),
        true,
    )]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(payload)])
        .expect("over-limit batch construction is infallible")
}

/// Scenario: A column note longer than the per-column limit fails the statement
#[test]
fn over_limit_column_note_fails_create_and_refresh() {
    setup();
    let mut conn = exa_conn();
    let wide = format!("{BASE_OVER_LIMIT}wide/p.parquet");
    delete_fixture_object(&wide);
    write_parquet_fixture(
        &format!("{BASE_OVER_LIMIT}small/p.parquet"),
        discovery_id_batch(1),
    );
    create_direct_vs(&mut conn, VS_OVER_LIMIT, CONN_NOTES, BASE_OVER_LIMIT);
    assert_eq!(served_tables(&mut conn, VS_OVER_LIMIT), ["SMALL"]);

    write_parquet_fixture(&wide, over_limit_struct_batch());
    let refresh = conn.try_execute(&format!("ALTER VIRTUAL SCHEMA {VS_OVER_LIMIT} REFRESH"));
    let create = try_create_direct_vs(&mut conn, VS_OVER_LIMIT, CONN_NOTES, BASE_OVER_LIMIT);
    delete_fixture_object(&wide);

    for (what, resp) in [("the REFRESH", &refresh), ("the CREATE", &create)] {
        assert_mentions(&error_text(resp, what), &["'PAYLOAD'", "'WIDE'", "2000000"]);
    }
}

fn refresh_key(base: &str, key: &str) -> String {
    format!("{base}{key}")
}

fn int64_column(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn utf8_column(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn put_refresh_file(base: &str, key: &str, columns: Vec<(&str, ArrayRef)>) {
    let batch = RecordBatch::try_from_iter_with_nullable(
        columns.into_iter().map(|(name, array)| (name, array, true)),
    )
    .unwrap_or_else(|e| panic!("build the refresh fixture batch for {key}: {e}"));
    write_parquet_fixture(&refresh_key(base, key), batch);
}

fn write_refresh_initial_objects() {
    put_refresh_file(
        BASE_REFRESH,
        "t_append/file1.parquet",
        vec![
            ("ID", int64_column(&[1, 2])),
            ("LABEL", utf8_column(&["a1", "a2"])),
        ],
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_evolve/file1.parquet",
        vec![
            ("ID", int64_column(&[1, 2])),
            ("QTY", Arc::new(Int32Array::from(vec![10, 20]))),
            ("LABEL", utf8_column(&["e1", "e2"])),
        ],
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_hive/p1.parquet",
        vec![("ID", int64_column(&[1])), ("LABEL", utf8_column(&["h1"]))],
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_emptied/file1.parquet",
        vec![("ID", int64_column(&[1]))],
    );
    put_fixture_object(
        &refresh_key(BASE_REFRESH, "t_emptied/_SUCCESS"),
        Bytes::from_static(b"ok"),
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_conflict/file1.parquet",
        vec![("ID", int64_column(&[1])), ("X", int64_column(&[42]))],
    );
    for skipped in REFRESH_SKIP_ONLY_DIRECTORIES {
        put_fixture_object(
            &refresh_key(BASE_REFRESH, &format!("{skipped}/_SUCCESS")),
            Bytes::from_static(b"ok"),
        );
    }
}

/// Directories that hold only a `_SUCCESS` object, so every listing skips them.
const REFRESH_SKIP_ONLY_DIRECTORIES: [&str; 4] =
    ["t_gone_req", "t_gone_unreq", "t_skip_req", "t_skip_unreq"];

fn write_refresh_stage_one_objects() {
    put_refresh_file(
        BASE_REFRESH,
        "t_new/file1.parquet",
        vec![
            ("ID", int64_column(&[100])),
            ("LABEL", utf8_column(&["n1"])),
        ],
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_append/file2.parquet",
        vec![("ID", int64_column(&[3])), ("LABEL", utf8_column(&["a3"]))],
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_evolve/file2.parquet",
        vec![
            ("ID", int64_column(&[3, 4])),
            ("QTY", int64_column(&[5_000_000_000, 50_000_000_000])),
            ("LABEL", utf8_column(&["e3", "e4"])),
            ("NEW_COL", utf8_column(&["x3", "x4"])),
        ],
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_hive/region=eu/p2.parquet",
        vec![("ID", int64_column(&[2])), ("LABEL", utf8_column(&["h2"]))],
    );
    delete_fixture_object(&refresh_key(BASE_REFRESH, "t_emptied/file1.parquet"));
}

fn assert_reads(conn: &mut ExaConn, case: &str, sql: &str, expected: &[&[Option<&str>]]) {
    let observed: Vec<Vec<Option<String>>> = conn
        .query_columns(sql)
        .iter()
        .map(|column| text_column(column))
        .collect();
    let expected: Vec<Vec<Option<String>>> = expected
        .iter()
        .map(|column| column.iter().map(|v| v.map(str::to_string)).collect())
        .collect();
    assert_eq!(observed, expected, "{case}: {sql}");
}

#[track_caller]
fn assert_fails_naming(conn: &mut ExaConn, case: &str, sql: &str, fragments: &[&str]) -> String {
    let msg = error_text(&conn.try_execute(sql), &format!("{case}: {sql}"));
    for fragment in fragments {
        assert!(
            msg.contains(fragment),
            "{case}: error must mention {fragment:?}: {msg}"
        );
    }
    msg
}

/// Scenario: Refresh re-enumerates the namespace and returns a refresh response
/// Scenario: Refresh reflects table and column structure changes
/// Scenario: Until a refresh, a query reads the current files under the declared columns
/// Scenario: Until a refresh, a file the declaration cannot hold fails the query and never returns a wrong value
/// Scenario: A refresh that a column pair fails keeps the previous declaration queryable
/// Scenario: A first-level directory holding no data file is skipped, not failed
/// Scenario: Every skipped table is recorded with its reason under every catalog kind
/// Scenario: A partial refresh drops a requested virtual table the source no longer serves
/// Scenario: A partial refresh merges SKIPPED_TABLES with the persisted list
/// Scenario: A partial refresh loads the metadata of the requested tables only
/// Scenario: A scoped refresh lists directory names and reads only the requested directories
#[test]
fn refresh_tracks_storage_changes_and_a_failed_refresh_keeps_the_schema() {
    setup();
    let mut conn = exa_conn();

    delete_fixture_prefix(BASE_REFRESH);
    write_refresh_initial_objects();
    create_direct_vs(&mut conn, VS_REFRESH, CONN_REFRESH, BASE_REFRESH);
    let initial_tables = ["T_APPEND", "T_CONFLICT", "T_EMPTIED", "T_EVOLVE", "T_HIVE"];
    assert_eq!(
        served_tables(&mut conn, VS_REFRESH),
        initial_tables,
        "setup: the initial objects serve five tables"
    );
    assert_eq!(
        declared_type(&mut conn, VS_REFRESH, "T_EVOLVE", "QTY"),
        "DECIMAL(10,0)",
        "setup: an INT32 column declares DECIMAL(10,0)"
    );

    write_refresh_stage_one_objects();
    let append = vs_table(VS_REFRESH, "T_APPEND");
    let evolve = vs_table(VS_REFRESH, "T_EVOLVE");
    let hive = vs_table(VS_REFRESH, "T_HIVE");
    let emptied = vs_table(VS_REFRESH, "T_EMPTIED");
    let new_table = vs_table(VS_REFRESH, "T_NEW");
    let secret = direct_storage_password().secret_key;

    assert_fails_naming(
        &mut conn,
        "A1",
        &format!("SELECT * FROM {new_table}"),
        &["T_NEW", "not found"],
    );
    assert_reads(
        &mut conn,
        "A2",
        &format!("SELECT ID, LABEL FROM {append} ORDER BY ID"),
        &[
            &[Some("1"), Some("2"), Some("3")],
            &[Some("a1"), Some("a2"), Some("a3")],
        ],
    );
    assert_fails_naming(
        &mut conn,
        "A3",
        &format!("SELECT NEW_COL FROM {evolve}"),
        &["NEW_COL", "not found"],
    );
    assert_reads(
        &mut conn,
        "A3",
        &format!("SELECT ID, LABEL FROM {evolve} ORDER BY ID"),
        &[
            &[Some("1"), Some("2"), Some("3"), Some("4")],
            &[Some("e1"), Some("e2"), Some("e3"), Some("e4")],
        ],
    );
    let evolve_refusal = [
        "'QTY'",
        "Int64",
        "Int32",
        "s3://warehouse/direct_refresh/t_evolve",
    ];
    for sql in [
        format!("SELECT ID, QTY FROM {evolve}"),
        format!("SELECT QTY FROM {evolve} WHERE ID = 3"),
    ] {
        let msg = assert_fails_naming(&mut conn, "A4", &sql, &evolve_refusal);
        assert!(
            !msg.contains(&secret),
            "A4: the error of {sql} must not leak credential values: {msg}"
        );
    }
    assert_fails_naming(
        &mut conn,
        "A6",
        &format!("SELECT REGION FROM {hive}"),
        &["REGION", "not found"],
    );
    assert_reads(
        &mut conn,
        "A6",
        &format!("SELECT ID, LABEL FROM {hive} ORDER BY ID"),
        &[&[Some("1"), Some("2")], &[Some("h1"), Some("h2")]],
    );
    assert_eq!(
        conn.query_row_count(&format!("SELECT ID FROM {emptied}")),
        0,
        "A7: a table that lost its last data file returns zero rows without an error before REFRESH"
    );

    conn.execute(&format!("ALTER VIRTUAL SCHEMA {VS_REFRESH} REFRESH"));

    let stage_one_tables = ["T_APPEND", "T_CONFLICT", "T_EVOLVE", "T_HIVE", "T_NEW"];
    assert_eq!(
        served_tables(&mut conn, VS_REFRESH),
        stage_one_tables,
        "A1/A7: REFRESH serves the new table and drops the emptied one"
    );
    assert_reads(
        &mut conn,
        "A1",
        &format!("SELECT ID, LABEL FROM {new_table}"),
        &[&[Some("100")], &[Some("n1")]],
    );
    assert_eq!(
        declared_columns(&mut conn, VS_REFRESH, "T_APPEND"),
        ["ID", "LABEL"],
        "A2: new files add no column"
    );
    assert_reads(
        &mut conn,
        "A2",
        &format!("SELECT ID, LABEL FROM {append} ORDER BY ID"),
        &[
            &[Some("1"), Some("2"), Some("3")],
            &[Some("a1"), Some("a2"), Some("a3")],
        ],
    );
    assert_eq!(
        declared_columns(&mut conn, VS_REFRESH, "T_EVOLVE"),
        ["ID", "QTY", "LABEL", "NEW_COL"],
        "A3: the new column follows the sampled ones"
    );
    assert_eq!(
        declared_type(&mut conn, VS_REFRESH, "T_EVOLVE", "NEW_COL"),
        VARCHAR_JSON,
        "A3: NEW_COL declares VARCHAR(2000000)"
    );
    assert_eq!(
        declared_type(&mut conn, VS_REFRESH, "T_EVOLVE", "QTY"),
        "DECIMAL(20,0)",
        "A4: the INT64 file widens QTY"
    );
    assert_reads(
        &mut conn,
        "A3/A4",
        &format!("SELECT ID, QTY, NEW_COL FROM {evolve} ORDER BY ID"),
        &[
            &[Some("1"), Some("2"), Some("3"), Some("4")],
            &[
                Some("10"),
                Some("20"),
                Some("5000000000"),
                Some("50000000000"),
            ],
            &[None, None, Some("x3"), Some("x4")],
        ],
    );
    assert_eq!(
        declared_columns(&mut conn, VS_REFRESH, "T_HIVE"),
        ["ID", "LABEL", "REGION"],
        "A6: the partition key follows the Parquet columns"
    );
    assert_eq!(
        declared_type(&mut conn, VS_REFRESH, "T_HIVE", "REGION"),
        VARCHAR_JSON,
        "A6: REGION declares VARCHAR(2000000)"
    );
    assert_reads(
        &mut conn,
        "A6",
        &format!("SELECT ID, REGION FROM {hive} ORDER BY ID"),
        &[&[Some("1"), Some("2")], &[None, Some("eu")]],
    );
    let reason = skip_reason(&mut conn, VS_REFRESH, "t_emptied");
    assert!(
        reason
            .as_deref()
            .is_some_and(|r| r.contains("holds no data file")),
        "A7: SKIPPED_TABLES must hold t_emptied as holding no data file: {reason:?}"
    );

    put_refresh_file(
        BASE_REFRESH,
        "t_conflict/file2.parquet",
        vec![("ID", int64_column(&[2])), ("X", utf8_column(&["hello"]))],
    );
    let conflict = vs_table(VS_REFRESH, "T_CONFLICT");
    let msg = assert_fails_naming(
        &mut conn,
        "A5",
        &format!("SELECT ID, X FROM {conflict}"),
        &[
            "'X'",
            "Utf8",
            "Int64",
            "s3://warehouse/direct_refresh/t_conflict",
        ],
    );
    assert!(
        !msg.contains(&secret),
        "A5: the error of SELECT ID, X must not leak credential values: {msg}"
    );
    assert_reads(
        &mut conn,
        "A5",
        &format!("SELECT ID FROM {conflict} ORDER BY ID"),
        &[&[Some("1"), Some("2")]],
    );
    let conflict_names = [
        "Parquet column 'X'",
        "Int64",
        "Utf8",
        "t_conflict/file1.parquet",
        "t_conflict/file2.parquet",
    ];
    let msg = assert_fails_naming(
        &mut conn,
        "A5",
        &format!("ALTER VIRTUAL SCHEMA {VS_REFRESH} REFRESH"),
        &conflict_names,
    );
    assert!(
        !msg.contains(&secret),
        "A5: the REFRESH error must not leak credential values: {msg}"
    );
    assert_eq!(
        served_tables(&mut conn, VS_REFRESH),
        stage_one_tables,
        "A5: a failed REFRESH keeps the previous table set"
    );
    assert_reads(
        &mut conn,
        "A5",
        &format!("SELECT ID, LABEL FROM {new_table}"),
        &[&[Some("100")], &[Some("n1")]],
    );
    assert_reads(
        &mut conn,
        "A5",
        &format!("SELECT ID, QTY, NEW_COL FROM {evolve} ORDER BY ID"),
        &[
            &[Some("1"), Some("2"), Some("3"), Some("4")],
            &[
                Some("10"),
                Some("20"),
                Some("5000000000"),
                Some("50000000000"),
            ],
            &[None, None, Some("x3"), Some("x4")],
        ],
    );

    put_refresh_file(
        BASE_REFRESH,
        "t_append/file3.parquet",
        vec![
            ("ID", int64_column(&[4])),
            ("LABEL", utf8_column(&["a4"])),
            ("EXTRA", utf8_column(&["x4"])),
        ],
    );
    put_refresh_file(
        BASE_REFRESH,
        "t_emptied/file2.parquet",
        vec![("ID", int64_column(&[5]))],
    );
    delete_fixture_object(&refresh_key(BASE_REFRESH, "t_new/file1.parquet"));
    for gone in ["t_gone_req", "t_gone_unreq"] {
        delete_fixture_object(&refresh_key(BASE_REFRESH, &format!("{gone}/_SUCCESS")));
        // SeaweedFS keeps listing an emptied directory until its own key is deleted.
        delete_fixture_object(&refresh_key(BASE_REFRESH, gone));
    }
    let conflict_columns = declared_columns(&mut conn, VS_REFRESH, "T_CONFLICT");
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS_REFRESH} REFRESH TABLES T_APPEND T_EMPTIED T_SKIP_REQ T_GONE_REQ"
    ));

    assert_eq!(
        declared_columns(&mut conn, VS_REFRESH, "T_APPEND"),
        ["ID", "LABEL", "EXTRA"],
        "B: REFRESH TABLES T_APPEND declares the new column"
    );
    assert_reads(
        &mut conn,
        "B",
        &format!("SELECT ID FROM {emptied}"),
        &[&[Some("5")]],
    );
    assert_eq!(
        declared_columns(&mut conn, VS_REFRESH, "T_CONFLICT"),
        conflict_columns,
        "B: the unrequested T_CONFLICT keeps its declaration"
    );
    assert_reads(
        &mut conn,
        "B",
        &format!("SELECT ID FROM {conflict} ORDER BY ID"),
        &[&[Some("1"), Some("2")]],
    );
    assert!(
        served_tables(&mut conn, VS_REFRESH).contains(&"T_NEW".to_string()),
        "B: the unrequested T_NEW stays declared although the listing now skips it"
    );
    let own_directories = [
        "t_emptied",
        "t_gone_req",
        "t_gone_unreq",
        "t_new",
        "t_skip_req",
        "t_skip_unreq",
    ];
    let recorded: Vec<String> = skipped_entries(&mut conn, VS_REFRESH)
        .into_iter()
        .map(|(table, _)| table)
        .filter(|table| own_directories.contains(&table.as_str()))
        .collect();
    assert_eq!(
        recorded,
        ["t_skip_req", "t_skip_unreq"],
        "B: SKIPPED_TABLES keeps the listed skips, fresh or persisted, and drops the rest"
    );

    delete_fixture_prefix(&refresh_key(BASE_REFRESH, "t_hive/"));
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS_REFRESH} REFRESH TABLES T_HIVE"
    ));
    assert!(
        !served_tables(&mut conn, VS_REFRESH).contains(&"T_HIVE".to_string()),
        "B: REFRESH TABLES drops T_HIVE once its directory holds no data file"
    );
    assert_eq!(
        skip_reason(&mut conn, VS_REFRESH, "t_hive").as_deref(),
        Some("holds no data file"),
        "B: SKIPPED_TABLES records the requested t_hive the load skipped"
    );
}

/// Scenario: A partial refresh resolves each requested name as a full refresh would
/// Scenario: Table naming and the identifier note round trip reuse the shared helpers
/// Scenario: Multi-level Iceberg namespaces flatten deterministically into Exasol table names
/// Scenario: Create virtual schema records each table's catalog identifier in the table's adapterNotes
/// Scenario: A scoped refresh lists directory names and reads only the requested directories
#[test]
fn refresh_tables_resolves_a_requested_name_as_a_full_refresh_would() {
    stack();
    let mut conn = exa_conn();
    let id_file = |key: &str, id: i64| {
        put_refresh_file(BASE_REFRESH_NAMES, key, vec![("ID", int64_column(&[id]))]);
    };
    let sales = vs_table(VS_REFRESH_NAMES, "SALES");

    delete_fixture_prefix(BASE_REFRESH_NAMES);
    id_file("Sales/file1.parquet", 1);
    id_file("other/file1.parquet", 3);
    put_fixture_object(
        &refresh_key(BASE_REFRESH_NAMES, "sales/_SUCCESS"),
        Bytes::from_static(b"ok"),
    );
    create_direct_vs(
        &mut conn,
        VS_REFRESH_NAMES,
        CONN_REFRESH_NAMES,
        BASE_REFRESH_NAMES,
    );
    for (table, directory) in [("SALES", "Sales"), ("OTHER", "other")] {
        assert_eq!(
            identifier_note(&mut conn, VS_REFRESH_NAMES, table).as_deref(),
            Some(directory),
            "CREATE records {table}'s original-cased directory name"
        );
    }

    let refresh_sales = format!("ALTER VIRTUAL SCHEMA {VS_REFRESH_NAMES} REFRESH TABLES SALES");
    conn.execute(&refresh_sales);
    assert_eq!(
        skip_reason(&mut conn, VS_REFRESH_NAMES, "sales").as_deref(),
        Some("holds no data file"),
        "REFRESH TABLES SALES loads the skipped sales and collides it with nothing"
    );
    assert_reads(
        &mut conn,
        "Sales",
        &format!("SELECT ID FROM {sales}"),
        &[&[Some("1")]],
    );

    id_file("sales/file1.parquet", 2);
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS_REFRESH_NAMES} REFRESH TABLES OTHER"
    ));
    let collision = ["collision", "'SALES'", "'Sales'", "'sales'"];
    assert_fails_naming(&mut conn, "partial", &refresh_sales, &collision);
    assert_fails_naming(
        &mut conn,
        "full",
        &format!("ALTER VIRTUAL SCHEMA {VS_REFRESH_NAMES} REFRESH"),
        &collision,
    );

    delete_fixture_prefix(&refresh_key(BASE_REFRESH_NAMES, "Sales/"));
    conn.execute(&refresh_sales);
    assert_eq!(
        identifier_note(&mut conn, VS_REFRESH_NAMES, "SALES").as_deref(),
        Some("sales"),
        "REFRESH TABLES SALES resolves the name afresh, not from the previous note"
    );
    assert_reads(
        &mut conn,
        "sales",
        &format!("SELECT ID FROM {sales}"),
        &[&[Some("2")]],
    );

    conn.execute(&format!("ALTER VIRTUAL SCHEMA {VS_REFRESH_NAMES} REFRESH"));
    for (table, directory) in [("SALES", "sales"), ("OTHER", "other")] {
        assert_eq!(
            identifier_note(&mut conn, VS_REFRESH_NAMES, table).as_deref(),
            Some(directory),
            "a full REFRESH keeps {table} on {directory}"
        );
    }
}

/// Scenario: A hidden table is never loaded and never recorded as skipped
/// Scenario: A partial refresh treats a hidden table as one the source does not serve
#[test]
fn hidden_directories_are_never_read_or_recorded_as_skipped() {
    stack();
    let mut conn = exa_conn();
    delete_fixture_prefix(BASE_TABLE_FILTER);
    put_refresh_file(
        BASE_TABLE_FILTER,
        "good/file1.parquet",
        vec![("ID", int64_column(&[1]))],
    );
    put_refresh_file(
        BASE_TABLE_FILTER,
        "conflict/file1.parquet",
        vec![("X", int64_column(&[42]))],
    );
    put_refresh_file(
        BASE_TABLE_FILTER,
        "conflict/file2.parquet",
        vec![("X", utf8_column(&["hello"]))],
    );
    put_fixture_object(
        &refresh_key(BASE_TABLE_FILTER, "empty/_SUCCESS"),
        Bytes::from_static(b"ok"),
    );

    let unfiltered = try_create_direct_vs(
        &mut conn,
        VS_TABLE_FILTER,
        CONN_TABLE_FILTER,
        BASE_TABLE_FILTER,
    );
    assert_mentions(
        &error_text(&unfiltered, "CREATE without a filter"),
        &["Parquet column 'X'", "Int64", "Utf8"],
    );

    create_virtual_schema_with_password(
        &mut conn,
        &direct_vs(VS_TABLE_FILTER, CONN_TABLE_FILTER)
            .with_property("TABLE_EXCLUDE", "CONFLICT, EMPTY"),
        BASE_TABLE_FILTER,
        &direct_storage_password(),
    );
    assert_eq!(served_tables(&mut conn, VS_TABLE_FILTER), ["GOOD"]);
    assert!(
        skipped_entries(&mut conn, VS_TABLE_FILTER).is_empty(),
        "a hidden directory is not recorded as skipped"
    );

    for statement in [
        format!("ALTER VIRTUAL SCHEMA {VS_TABLE_FILTER} REFRESH"),
        format!("ALTER VIRTUAL SCHEMA {VS_TABLE_FILTER} SET TABLE_EXCLUDE = 'CONFLICT, EMPTY'"),
    ] {
        conn.execute(&statement);
        assert_eq!(
            served_tables(&mut conn, VS_TABLE_FILTER),
            ["GOOD"],
            "{statement} must serve only the exposed table"
        );
        assert!(
            skipped_entries(&mut conn, VS_TABLE_FILTER).is_empty(),
            "{statement} must record no hidden directory as skipped"
        );
    }

    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {VS_TABLE_FILTER} REFRESH TABLES GOOD CONFLICT"
    ));
    assert_eq!(
        served_tables(&mut conn, VS_TABLE_FILTER),
        ["GOOD"],
        "REFRESH TABLES cannot add a hidden table back"
    );
}

/// Each name holds a character `object_store`'s `PathPart::from` escapes, or a URL parse decodes
/// or cuts at.
const AWKWARD_DIRECTORIES: [&str; 14] = [
    "tpct%3D",
    "thash#",
    "tquery?",
    "tstar*",
    "ttilde~",
    "tbracket[x]",
    "tbrace{x}",
    "tcaret^",
    "tpipe|",
    "tspace x",
    "tplus+",
    "tamp&",
    "teuro€",
    "teq=x",
];

/// Scenario: A first-level directory whose name needs escaping is served and read
#[test]
fn directories_whose_names_need_escaping_are_served_and_read() {
    stack();
    let mut conn = exa_conn();
    delete_fixture_prefix(BASE_AWKWARD);
    for (id, directory) in AWKWARD_DIRECTORIES.iter().enumerate() {
        put_refresh_file(
            BASE_AWKWARD,
            &format!("{directory}/f%3D#€.parquet"),
            vec![("ID", int64_column(&[id as i64]))],
        );
    }

    create_direct_vs(&mut conn, VS_AWKWARD, CONN_AWKWARD, BASE_AWKWARD);

    let expected: BTreeSet<String> = AWKWARD_DIRECTORIES
        .iter()
        .map(|directory| directory.to_uppercase())
        .collect();
    assert_eq!(
        served_tables(&mut conn, VS_AWKWARD)
            .into_iter()
            .collect::<BTreeSet<_>>(),
        expected,
        "every directory is a table; skipped: {:?}",
        skipped_entries(&mut conn, VS_AWKWARD)
    );
    for (id, directory) in AWKWARD_DIRECTORIES.iter().enumerate() {
        let sql = format!(
            "SELECT ID FROM \"{VS_AWKWARD}\".\"{}\"",
            directory.to_uppercase()
        );
        let ids: Vec<i64> = conn.query_columns(&sql)[0].iter().map(parse_int).collect();
        assert_eq!(ids, [id as i64], "{directory} reads its own file");
    }
}

/// Scenario: A CONNECTION without storage credentials reads a public S3 bucket unsigned
#[test]
fn a_connection_without_credentials_reads_a_public_bucket_unsigned() {
    stack();
    let mut conn = exa_conn();
    put_refresh_file(
        BASE_PUBLIC,
        "events/part-0.parquet",
        vec![("ID", int64_column(&[1, 2, 3]))],
    );

    create_virtual_schema_with_password(
        &mut conn,
        &direct_vs(VS_PUBLIC, CONN_PUBLIC),
        BASE_PUBLIC,
        &CatalogConnectionPassword {
            access_key: String::new(),
            secret_key: String::new(),
            ..direct_storage_password()
        },
    );

    let sql = format!(
        "SELECT ID FROM {} ORDER BY ID",
        vs_table(VS_PUBLIC, "EVENTS")
    );
    let ids: Vec<i64> = conn.query_columns(&sql)[0].iter().map(parse_int).collect();
    assert_eq!(ids, [1, 2, 3], "the public bucket's rows read unsigned");
    let pushed = explain_virtual_sql(&mut conn, &sql);
    assert!(
        pushed.contains(SCAN_SCRIPT_NAME),
        "the rows must come from the scan UDF: {pushed}"
    );
}

/// Scenario: An absent description declares no comment
#[test]
fn direct_storage_declares_no_comment() {
    setup();
    let counts = exa_conn().query_columns(&format!(
        "SELECT (SELECT COUNT(*) FROM SYS.EXA_ALL_TABLES WHERE TABLE_SCHEMA = '{VS_DIRECT}'), \
                (SELECT COUNT(*) FROM SYS.EXA_ALL_TABLES WHERE TABLE_SCHEMA = '{VS_DIRECT}' \
                   AND TABLE_COMMENT IS NOT NULL), \
                (SELECT COUNT(*) FROM SYS.EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = '{VS_DIRECT}' \
                   AND COLUMN_COMMENT IS NOT NULL)"
    ));
    assert_ne!(
        counts[0][0],
        serde_json::json!(0),
        "the fixture must list tables"
    );
    assert_eq!(counts[1][0], serde_json::json!(0), "no table comment");
    assert_eq!(counts[2][0], serde_json::json!(0), "no column comment");
}

/// 2^53 + 1, the least positive integer `Float64` does not hold.
const BEYOND_FLOAT64: i64 = 9_007_199_254_740_993;

/// Each stored integer type at its minimum (`ID` 1) and maximum (`ID` 2), `INT64` at
/// ±(2^53 + 1), a `DECIMAL(22,2)` past `Float64`'s exact digits, 32-bit and 64-bit floats holding
/// 0.12, and a NULL row (`ID` 5).
fn stored_numerics_batch() -> RecordBatch {
    let decimal = |values: [Option<i128>; 6], precision, scale| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values.to_vec())
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        )
    };
    let max_36 = 10i128.pow(36) - 1;
    let d22 = i128::from(BEYOND_FLOAT64);
    let columns: Vec<(&str, ArrayRef)> = vec![
        // Row 6 holds an INT past 2^24 beside a NULL 32-bit float, and -0.4, whose ROUND is -0.0.
        ("ID", Arc::new(Int64Array::from_iter_values(1..=6))),
        (
            "I8",
            Arc::new(Int8Array::from(vec![
                Some(i8::MIN),
                Some(i8::MAX),
                Some(0),
                Some(5),
                None,
                None,
            ])),
        ),
        (
            "I16",
            Arc::new(Int16Array::from(vec![
                Some(i16::MIN),
                Some(i16::MAX),
                Some(0),
                Some(5),
                None,
                None,
            ])),
        ),
        (
            "I32",
            Arc::new(Int32Array::from(vec![
                Some(i32::MIN),
                Some(i32::MAX),
                Some(0),
                Some(5),
                None,
                Some(1_741_606_366),
            ])),
        ),
        (
            "I64",
            Arc::new(Int64Array::from(vec![
                Some(-BEYOND_FLOAT64),
                Some(BEYOND_FLOAT64),
                Some(i64::MAX),
                Some(5),
                None,
                None,
            ])),
        ),
        (
            "U8",
            Arc::new(UInt8Array::from(vec![
                Some(0),
                Some(u8::MAX),
                Some(1),
                Some(5),
                None,
                None,
            ])),
        ),
        (
            "U16",
            Arc::new(UInt16Array::from(vec![
                Some(0),
                Some(u16::MAX),
                Some(1),
                Some(5),
                None,
                None,
            ])),
        ),
        (
            "U32",
            Arc::new(UInt32Array::from(vec![
                Some(0),
                Some(u32::MAX),
                Some(1),
                Some(5),
                None,
                None,
            ])),
        ),
        (
            "U64",
            Arc::new(UInt64Array::from(vec![
                Some(0),
                Some(u64::MAX),
                Some(BEYOND_FLOAT64 as u64),
                Some(5),
                None,
                None,
            ])),
        ),
        (
            "D9",
            decimal(
                [
                    Some(-999_999_999),
                    Some(999_999_999),
                    Some(0),
                    Some(5),
                    None,
                    None,
                ],
                9,
                0,
            ),
        ),
        (
            "D36",
            decimal(
                [Some(-max_36), Some(max_36), Some(0), Some(5), None, None],
                36,
                0,
            ),
        ),
        (
            "D22",
            decimal(
                [Some(-d22), Some(d22), Some(0), Some(150), None, None],
                22,
                2,
            ),
        ),
        (
            "F32",
            Arc::new(Float32Array::from(vec![
                Some(0.12f32),
                Some(-2.5),
                Some(0.0),
                Some(16_777_216.0),
                None,
                None,
            ])),
        ),
        (
            "F64",
            Arc::new(Float64Array::from(vec![
                Some(0.12),
                Some(-2.5),
                Some(0.0),
                Some(1234.5),
                None,
                Some(-0.4),
            ])),
        ),
        (
            "D",
            Arc::new(Date32Array::from(vec![
                Some(0),
                Some(19_000),
                Some(-1),
                Some(11_016),
                None,
                None,
            ])),
        ),
        (
            "TS",
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(0),
                Some(1_700_000_000_123_000),
                Some(-1_000),
                Some(951_782_400_000_000),
                None,
                None,
            ])),
        ),
        (
            "B",
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
                Some(false),
                None,
                None,
            ])),
        ),
        (
            "S",
            Arc::new(StringArray::from(vec![
                Some("abc"),
                Some("abcdefg"),
                Some("x"),
                Some("12345"),
                None,
                None,
            ])),
        ),
    ];
    RecordBatch::try_from_iter_with_nullable(
        columns.into_iter().map(|(name, array)| (name, array, true)),
    )
    .unwrap()
}

/// The columns of [`stored_numerics_batch`] but `ID`.
const STORED_NUMERICS_COLUMNS: &str =
    "I8, I16, I32, I64, U8, U16, U32, U64, D9, D36, D22, F32, F64, D, TS, B, S";

/// `STORED_NUMERICS` over the direct-storage virtual schema, with its native copy written.
fn stored_numerics(conn: &mut ExaConn) -> String {
    let table = vs_table(VS_DIRECT, "STORED_NUMERICS");
    create_native_copy(conn, &table, STORED_NUMERICS_COLUMNS);
    table
}

/// The expressions of the scalar function sweep: the spike's for #770, then one per migrated
/// function it lacked.
fn sweep_expressions() -> Vec<String> {
    let mut expressions = Vec::new();
    for column in [
        "I8", "I16", "I32", "I64", "U8", "U32", "U64", "D9", "D22", "F32", "F64",
    ] {
        for form in [
            "TRUNC({})",
            "FLOOR({})",
            "CEIL({})",
            "ROUND({})",
            "ROUND({}, -1)",
            "TRUNC({}, -1)",
            "ROUND({}, 1)",
            "ABS({})",
            "SQRT(ABS({}))",
            "{} + 1",
            "{} - 1",
            "1 - {}",
            "{} * 3",
            "{} * 1.5",
            "{} + F32",
            "{} - I8",
        ] {
            expressions.push(form.replace("{}", column));
        }
    }
    for expression in [
        "ABS(D36)",
        "TRUNC(D36)",
        "ROUND(D36, -1)",
        "D36 - 1",
        "D36 * 2",
        "TRUNC(I64 + 1)",
        "ABS(I8 - 1)",
        "TRUNC(SQRT(ABS(F32)), 1)",
        "ABS(NULLIFZERO(I8))",
        "ABS(ZEROIFNULL(F32)) + 1",
        "ABS(GREATEST(F32, F32)) + 1",
        "ABS(GREATEST(I8, I8))",
        "ABS(CASE WHEN ID > 0 THEN I8 END)",
        "ABS(CASE WHEN ID > 0 THEN F32 ELSE 0.5 END) + 1",
        "ABS(LENGTH(CAST(I8 AS VARCHAR(10))))",
        "ABS(DIV(I64, 2))",
        "TRUNC(I64 / 2)",
        "ABS(MOD(I8, 3))",
        "ABS(-I8)",
        "CAST(F32 AS DOUBLE) + 1",
        "ABS(CAST(F32 AS DECIMAL(9,2)))",
        "CAST(TRUNC(I64) AS VARCHAR(40))",
        "TRUNC(I32) || 'x'",
        "ABS(YEAR(D))",
        "ABS(D - D)",
        "D + 1",
        "1 + D",
        "D - 1",
        "D + B",
        "D + F64",
        "D - D22 * 0",
        "TS + 1",
        "TS - I8",
        "TS + B",
        "I8 + TS",
        "D - D",
        "TS + 1.5",
        "D + I8",
        "D - U8",
        "TRUNC(D)",
        "TRUNC(TS)",
        "TRUNC(D, 'MM')",
        "ROUND(TS, 'HH')",
        "ROUND(D22, I8)",
        "TRUNC(F64, ID)",
        "DATE_TRUNC('month', D)",
        "B + 1",
        "ABS(B)",
        "MOD(I32, 7)",
        "DIV(I32, 7)",
        "EXP(F32)",
        "LN(ABS(F32) + 1)",
        "LOG(2, ABS(F64) + 1)",
        "POWER(F32, 2)",
        "SIN(F32)",
        "ATAN2(F32, F64)",
        "DEGREES(F32)",
        "ADD_DAYS(D, I8)",
        "(I32 - I16) / 2",
        "(I32 - I16) / 3",
        "LENGTH(S) / 2",
        "I32 / LENGTH(S)",
        "SQRT(ABS(I32)) / 2",
        "ABS(F64) / 2",
        "LN(ABS(F64) + 1) / LN(2)",
        "(F64 / 3) / 7",
        "(I32 / 3) / 7",
        "ROUND(F32, 2)",
        "TRUNC(F32, 2)",
        "I64 + SIGN(F64)",
        "SIGN(F64) / 3",
        // ATAN2 over valid arguments; `ATAN2(F32, F64)` meets the documented (0, 0) pair.
        "ATAN2(F32, F64 + 10)",
        "I64 / 2",
        "D22 / 2",
        "I32 / 25",
        "I64 / 1024",
        "D22 / 0.5",
        "I32 / 0.001",
        "I32 / -4",
        "D36 / 2",
        "I64 / NULLIFZERO(I32)",
        "D22 / 3",
        "COALESCE(F32, I32) * 2",
        "CASE WHEN ID > 5 THEN F32 ELSE I32 END",
        "NULLIFZERO(ROUND(F64))",
        "100 / NULLIFZERO(ROUND(F64))",
        "NULLIF(ROUND(F64), 0)",
        "CASE ROUND(F64) WHEN 0 THEN 1 ELSE 2 END",
    ] {
        expressions.push(expression.to_string());
    }
    expressions
}

/// Where the sweep places an expression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Position {
    Select,
    Where,
    GroupBy,
    Max,
}

const POSITIONS: [Position; 4] = [
    Position::Select,
    Position::Where,
    Position::GroupBy,
    Position::Max,
];

/// Sweep expressions whose result is a DATE or TIMESTAMP, so `WHERE` compares them with a date.
const DATE_RESULTS: &[&str] = &[
    "D + 1",
    "1 + D",
    "D - 1",
    "D + B",
    "D + F64",
    "D - D22 * 0",
    "TS + 1",
    "TS - I8",
    "TS + B",
    "I8 + TS",
    "TS + 1.5",
    "D + I8",
    "D - U8",
    "TRUNC(D)",
    "TRUNC(TS)",
    "TRUNC(D, 'MM')",
    "ROUND(TS, 'HH')",
    "DATE_TRUNC('month', D)",
    "ADD_DAYS(D, I8)",
];

/// `expression` at `position` in a query over `{T}`.
fn sweep_query(expression: &str, position: Position) -> String {
    let bound = if DATE_RESULTS.contains(&expression) {
        "DATE '2000-01-01'"
    } else {
        "1"
    };
    match position {
        Position::Select => format!("SELECT ID, {expression} FROM {{T}}"),
        Position::Where => format!("SELECT ID FROM {{T}} WHERE {expression} > {bound}"),
        Position::GroupBy => {
            format!("SELECT {expression}, COUNT(*) FROM {{T}} GROUP BY {expression}")
        }
        Position::Max => format!("SELECT MAX({expression}) FROM {{T}}"),
    }
}

/// The pushdown text that shows the scan computes the expression at `position`.
fn scan_marker(position: Position) -> &'static str {
    match position {
        Position::Select => r#"{"expr":"#,
        Position::Where => r#""filter":"#,
        Position::GroupBy => r#""group_keys":"#,
        Position::Max => r#""arg_expr":"#,
    }
}

/// What a sweep case shows where it is not the default: computed in the scan, with native rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    /// Exasol computes it, with native rows.
    InExasol,
    /// Native Exasol fails it, and the scan fails with the same error.
    NativeError,
    /// Both fail, each error holding its text, with different messages, which is no deviation
    /// (mission, Core Capability 12). The text keeps an unrelated failure, such as a VM crash, out.
    BothFail {
        scan: &'static str,
        native: &'static str,
    },
    /// A value difference `docs/semantic-differences.md` lists.
    Documented,
}

const OUT_OF_RANGE_TEXT: &str = "numeric value out of range";

const OUT_OF_RANGE: Outcome = Outcome::BothFail {
    scan: OUT_OF_RANGE_TEXT,
    native: OUT_OF_RANGE_TEXT,
};

const VALUE_POSITIONS: &[Position] = &[Position::Select, Position::GroupBy, Position::Max];

/// Each sweep expression whose outcome at some positions is not the default. `ABS(B)` ran in the
/// scan on `main` and moved by intent: a BOOLEAN `ABS` does not take.
const SWEEP_EXCEPTIONS: &[(&str, &[Position], Outcome)] = &[
    ("TS + 1.5", &POSITIONS, Outcome::InExasol),
    ("TRUNC(D)", &POSITIONS, Outcome::InExasol),
    ("TRUNC(TS)", &POSITIONS, Outcome::InExasol),
    ("TRUNC(D, 'MM')", &POSITIONS, Outcome::InExasol),
    ("ROUND(TS, 'HH')", &POSITIONS, Outcome::InExasol),
    ("ROUND(D22, I8)", &POSITIONS, Outcome::InExasol),
    ("TRUNC(F64, ID)", &POSITIONS, Outcome::InExasol),
    ("B + 1", &POSITIONS, Outcome::InExasol),
    ("ABS(B)", &POSITIONS, Outcome::InExasol),
    // Exasol's quotient is a DOUBLE past 36 digits, which an exact product does not reproduce.
    ("D36 / 2", &POSITIONS, Outcome::InExasol),
    // Text compared with a number converts by the session's NLS settings.
    (
        "CAST(TRUNC(I64) AS VARCHAR(40))",
        &[Position::Where],
        Outcome::InExasol,
    ),
    (
        "TRUNC(I32) || 'x'",
        &[Position::Where],
        Outcome::NativeError,
    ),
    ("EXP(F32)", VALUE_POSITIONS, Outcome::NativeError),
    // Past 36 digits, and 16777216 cast to DECIMAL(9,2).
    ("ROUND(D36, -1)", VALUE_POSITIONS, OUT_OF_RANGE),
    (
        "D36 - 1",
        &[Position::Select, Position::GroupBy],
        OUT_OF_RANGE,
    ),
    ("D36 * 2", VALUE_POSITIONS, OUT_OF_RANGE),
    (
        "ABS(CAST(F32 AS DECIMAL(9,2)))",
        &POSITIONS,
        Outcome::BothFail {
            scan: "Failed to cast",
            native: OUT_OF_RANGE_TEXT,
        },
    ),
    ("D22 + F32", VALUE_POSITIONS, Outcome::Documented),
    ("SQRT(ABS(D22))", VALUE_POSITIONS, Outcome::Documented),
    ("D22 / 3", VALUE_POSITIONS, Outcome::Documented),
    ("ATAN2(F32, F64)", &POSITIONS, Outcome::Documented),
];

fn sweep_outcome(expression: &str, position: Position) -> Option<Outcome> {
    SWEEP_EXCEPTIONS
        .iter()
        .find(|(e, positions, _)| *e == expression && positions.contains(&position))
        .map(|(_, _, outcome)| *outcome)
}

/// Scenario: A stored integer or 32-bit float computes in its Exasol type
/// Scenario: A scalar call over argument types its function does not take runs in Exasol
#[test]
fn scalar_function_sweep_matches_native() {
    setup();
    let mut conn = exa_conn();
    let table = stored_numerics(&mut conn);
    let cases: Vec<(String, Position)> = sweep_expressions()
        .into_iter()
        .flat_map(|e| POSITIONS.map(|p| (e.clone(), p)))
        .collect();
    let failures = map_cases(&cases, exa_conn, |conn, (expression, position)| {
        let query = sweep_query(expression, *position);
        let marker = scan_marker(*position);
        let compare = |conn: &mut ExaConn, path, expect| {
            native_copy_mismatch(conn, &table, NATIVE_COPY, &query, path, expect)
        };
        match sweep_outcome(expression, *position) {
            None => compare(conn, PathCheck::Has(marker), Expect::Rows),
            Some(Outcome::InExasol) => compare(conn, PathCheck::Lacks(marker), Expect::Rows),
            Some(Outcome::NativeError) => compare(conn, PathCheck::Unchecked, Expect::Error),
            Some(Outcome::BothFail { scan, native }) => {
                let error = |conn: &mut ExaConn, t: &str| {
                    let resp = conn.try_execute(&query.replace("{T}", t));
                    (resp["status"] == "error").then(|| resp["exception"]["text"].to_string())
                };
                let got = (error(conn, &table), error(conn, NATIVE_COPY));
                let holds = |e: &Option<String>, text| e.as_ref().is_some_and(|e| e.contains(text));
                (!(holds(&got.0, scan) && holds(&got.1, native))).then(|| {
                    format!("`{query}` must fail with `{scan}` and natively `{native}`: {got:?}")
                })
            }
            Some(Outcome::Documented) => None,
        }
    });
    let failures: Vec<String> = failures.into_iter().flatten().collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: A stored integer or 32-bit float computes in its Exasol type
#[test]
fn stored_numeric_types_compute_in_exasol_types() {
    setup();
    let mut conn = exa_conn();
    let table = stored_numerics(&mut conn);
    // A 32-bit 0.12 computes as the DOUBLE 0.11999999731779099 on both sides, so every row holds.
    // SIGN is DECIMAL(1,0), so 2^53 + 1 plus SIGN(-2.5) is exactly 2^53, not 2^53 - 1.
    let cases = [
        "SELECT ID FROM {T} WHERE F32 + 1 = CAST(F32 AS DOUBLE) + 1",
        "SELECT ID FROM {T} WHERE I64 + SIGN(F64) = 9007199254740992",
    ];
    let failures = map_cases(&cases, exa_conn, |conn, query| {
        native_copy_mismatch(
            conn,
            &table,
            NATIVE_COPY,
            query,
            PathCheck::Has(r#""filter":"#),
            Expect::Rows,
        )
    });
    let failures: Vec<String> = failures.into_iter().flatten().collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: A scalar call over argument types its function does not take runs in Exasol
#[test]
fn calls_over_untaken_argument_types_run_in_exasol() {
    setup();
    let mut conn = exa_conn();
    let table = stored_numerics(&mut conn);
    // Exasol rejects a DATE argument of SQRT before it pushes anything down. The sweep covers
    // `ABS(B)` in every position.
    let found = native_copy_mismatch(
        &mut conn,
        &table,
        NATIVE_COPY,
        "SELECT ID, SQRT(D) FROM {T}",
        PathCheck::Unchecked,
        Expect::Error,
    );
    assert!(found.is_none(), "{found:?}");
}

/// Scenario: A division of a wide integer or a scaled DECIMAL computes in DOUBLE in the scan
/// Scenario: A division by a literal of only factors 2 and 5 multiplies by its exact reciprocal
/// Scenario: FLOAT_DIV renders true float division in the DataFusion dialect
#[test]
fn dividing_wide_integers_and_scaled_decimals_stays_in_the_scan() {
    setup();
    let mut conn = exa_conn();
    let table = stored_numerics(&mut conn);
    // 4 / 4 keeps the DOUBLE quotient exact, so a native comparison holds.
    let cases: Vec<(String, &[PathCheck])> = vec![
        (
            "SELECT SUM(I64 / NULLIFZERO(I32)) FROM {T} WHERE ID = 4".to_string(),
            &[PathCheck::Has(r#""arg_expr":"#)],
        ),
        (
            "SELECT ID FROM {T} WHERE I64 / NULLIFZERO(I32) > 50000".to_string(),
            &[PathCheck::Has(r#""filter":"#)],
        ),
        (
            "SELECT SUM(I32) FROM {T} WHERE I64 / 100 > 5".to_string(),
            &[PathCheck::Has(r#""filter":"#), PathCheck::Split],
        ),
        (
            "SELECT MAX(COALESCE(F32, I32) * 2) + 1 FROM {T}".to_string(),
            &[PathCheck::Split],
        ),
        (
            "SELECT MAX(100 / NULLIFZERO(ROUND(F64)) * 2) + 1 FROM {T}".to_string(),
            &[PathCheck::Split],
        ),
        (
            "SELECT COUNT(*) FROM {T} GROUP BY NULLIFZERO(ROUND(F64)) ORDER BY 1".to_string(),
            &[PathCheck::Split],
        ),
        // Exasol folds 5 * 5 before the adapter sees it, so the reciprocal rewrite still applies.
        // A DOUBLE quotient returns the same rows here, so the plan pins the exact product.
        (
            "SELECT ID FROM {T} WHERE (I32 / (5 * 5)) * (5 * 5) = I32".to_string(),
            &[PathCheck::Has(r#""filter":"#), PathCheck::Has("* 0.04)")],
        ),
    ];
    let failures = map_cases(&cases, exa_conn, |conn, (query, paths)| {
        native_copy_mismatch(
            conn,
            &table,
            NATIVE_COPY,
            query,
            PathCheck::Unchecked,
            Expect::Rows,
        )
        .or_else(|| {
            // One pushdown statement serves every path check of the case.
            let plan = isolated_pushdown_statement(conn, &query.replace("{T}", &table));
            let path = paths.iter().find(|path| !path.holds(query, &plan))?;
            Some(format!("`{query}` must take {path:?}: {plan}"))
        })
    });
    let failures: Vec<String> = failures.into_iter().flatten().collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Scenario: A division of a wide integer or a scaled DECIMAL computes in DOUBLE in the scan
#[test]
fn a_scaled_decimal_quotient_differs_from_native_in_its_last_digits() {
    setup();
    let mut conn = exa_conn();
    let table = stored_numerics(&mut conn);
    let query = "SELECT D22 / 3 FROM {T} WHERE ID = 2";
    let plan = explain_virtual_sql(&mut conn, &query.replace("{T}", &table));
    assert!(plan.contains("vs_checked_float_div"), "{plan}");
    let quotient = |conn: &mut ExaConn, from: &str| {
        let resp = conn.execute(&query.replace("{T}", from));
        let result_set = &resp["responseData"]["results"][0]["resultSet"];
        parse_numeric(&conn.fetch_result_columns(result_set)[0][0])
    };
    // docs/semantic-differences.md: Float64 rounds the 16-digit dividend before it divides.
    assert_eq!(quotient(&mut conn, &table), 30_023_997_515_803.312);
    assert_eq!(quotient(&mut conn, NATIVE_COPY), 30_023_997_515_803.305);
}
