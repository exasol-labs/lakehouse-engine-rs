//! A direct-storage table whose row groups are larger than the scan's read budget, queried in
//! every pushed shape. FAILS (never skips) when the stack is unreachable.

use crate::common::e2e_harness::{
    PathCheck, SCAN_FILTER, VsProps, case_failures, create_virtual_schema_with_password, exa_conn,
    explain_virtual_sql, value_to_string,
};
use crate::common::exasol_ws::ExaConn;
use crate::common::raw_parquet::{encode_parquet_with, put_fixture_object, write_parquet_fixture};
use crate::fixtures::{direct_storage_password, stack, vs_table};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

use std::sync::{Arc, OnceLock};

const BASE: &str = "s3://warehouse/read_budget/";
const VS: &str = "READ_BUDGET_VS";
const CONN: &str = "READ_BUDGET_CREDS";

/// At `MEMORY_POOL_FRACTION = 0.01` the pool is its 256 MiB floor and the read budget 128 MiB, so
/// one row group of this size takes the whole budget.
const MIN_ROW_GROUP_BYTES: usize = 147 * 1024 * 1024;
const ROW_GROUPS: i64 = 3;
const ROWS_PER_GROUP: i64 = 160_000;
const ROWS: i64 = ROW_GROUPS * ROWS_PER_GROUP;
const PAD_CHARS: usize = 1_000;
const KEYS: i64 = 100;
/// The dimension holds half of the fact's keys, so a left join leaves half of the rows unmatched.
const DIM_KEYS: i64 = KEYS / 2;
/// Above DataFusion's 512 KiB metadata size hint, so the wide dimension's reader takes a share.
const WIDE_ROWS: i64 = 2_000;

fn payload(id: i64) -> String {
    format!("{id:0>PAD_CHARS$}")
}

fn label(k: i64) -> String {
    format!("label-{k}")
}

/// `id`, `k = id % KEYS` and a `payload` that neither compresses nor dictionary-encodes, in
/// `ROW_GROUPS` row groups of at least `MIN_ROW_GROUP_BYTES`.
fn big_table() -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP as usize))
        .set_column_dictionary_enabled(ColumnPath::from("payload"), false)
        .build();
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(properties))
        .expect("open the big table's writer");
    for group in 0..ROW_GROUPS {
        let ids = group * ROWS_PER_GROUP..(group + 1) * ROWS_PER_GROUP;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone())),
                Arc::new(Int64Array::from_iter_values(
                    ids.clone().map(|id| id % KEYS),
                )),
                Arc::new(StringArray::from_iter_values(ids.map(payload))),
            ],
        )
        .expect("build a row group of the big table");
        writer.write(&batch).expect("write a row group");
    }
    writer.close().expect("close the big table's writer");
    let bytes = Bytes::from(buffer);

    let footer = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .expect("read the big table's footer");
    let sizes: Vec<i64> = footer
        .row_groups()
        .iter()
        .map(|group| group.compressed_size())
        .collect();
    assert!(
        sizes.len() == ROW_GROUPS as usize
            && sizes
                .iter()
                .all(|&size| size as usize >= MIN_ROW_GROUP_BYTES),
        "the big table must hold {ROW_GROUPS} row groups of at least {MIN_ROW_GROUP_BYTES} bytes \
         so the read budget binds, got {sizes:?}"
    );
    bytes
}

static SETUP_DONE: OnceLock<()> = OnceLock::new();

fn setup() {
    SETUP_DONE.get_or_init(|| {
        stack();
        put_fixture_object(&format!("{BASE}big/part-0.parquet"), big_table());
        let dim = RecordBatch::try_from_iter([
            (
                "k",
                Arc::new(Int64Array::from_iter_values(0..DIM_KEYS)) as _,
            ),
            (
                "label",
                Arc::new(StringArray::from_iter_values((0..DIM_KEYS).map(label))) as _,
            ),
        ])
        .expect("build the dimension");
        write_parquet_fixture(&format!("{BASE}dim/part-0.parquet"), dim);
        let wide = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..WIDE_ROWS)) as _,
            ),
            (
                "note",
                Arc::new(StringArray::from_iter_values((0..WIDE_ROWS).map(payload))) as _,
            ),
        ])
        .expect("build the wide dimension");
        put_fixture_object(
            &format!("{BASE}wide/part-0.parquet"),
            encode_parquet_with(
                &wide,
                WriterProperties::builder()
                    .set_column_dictionary_enabled(ColumnPath::from("note"), false)
                    .build(),
            ),
        );

        create_virtual_schema_with_password(
            &mut exa_conn(),
            &VsProps::new(VS, "")
                .with_catalog_kind("DIRECT_STORAGE")
                .with_catalog_conn_name(CONN)
                .with_property("MEMORY_POOL_FRACTION", "0.01")
                .with_property("DATAFUSION_THREADING_MODE", "FIXED")
                .with_property("DATAFUSION_THREADS_PER_UDF", "4")
                .with_property("DATAFUSION_TARGET_PARTITIONS", "8"),
            BASE,
            &direct_storage_password(),
        );
    });
}

/// A session whose statements end at a timeout, so a scan stuck on the read budget fails its case
/// instead of stalling the suite.
fn timed_conn() -> ExaConn {
    let mut conn = exa_conn();
    conn.execute("ALTER SESSION SET QUERY_TIMEOUT = 300");
    conn
}

fn sorted_rows(conn: &mut ExaConn, sql: &str) -> Vec<Vec<String>> {
    let columns = conn.query_columns(sql);
    let rows = columns.first().map_or(0, Vec::len);
    let mut rows: Vec<Vec<String>> = (0..rows)
        .map(|row| columns.iter().map(|c| value_to_string(&c[row])).collect())
        .collect();
    rows.sort();
    rows
}

fn rows<const N: usize>(rows: impl IntoIterator<Item = [String; N]>) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = rows.into_iter().map(Vec::from).collect();
    rows.sort();
    rows
}

struct Shape {
    name: &'static str,
    /// Names the big table `{B}`, the dimension `{D}`, and the wide dimension `{W}`.
    sql: &'static str,
    path: PathCheck<'static>,
    expected: Vec<Vec<String>>,
}

/// Scenario: A scan whose row groups exceed the read budget returns the same rows in every pushed shape
#[test]
fn every_pushed_shape_returns_the_source_rows_when_row_groups_exceed_the_read_budget() {
    setup();
    let n = |value: i64| value.to_string();
    let shapes = vec![
        Shape {
            name: "filter",
            sql: "SELECT id FROM {B} WHERE k = 7 AND MOD(id, 10000) = 7",
            path: PathCheck::Has(SCAN_FILTER),
            expected: rows((0..ROWS).filter(|id| id % 10_000 == 7).map(|id| [n(id)])),
        },
        Shape {
            name: "aggregate",
            sql: "SELECT COUNT(*), MAX(payload) FROM {B}",
            path: PathCheck::Split,
            expected: rows([[n(ROWS), payload(ROWS - 1)]]),
        },
        Shape {
            name: "grouped aggregate",
            sql: "SELECT k, COUNT(*) FROM {B} GROUP BY k",
            path: PathCheck::Split,
            expected: rows((0..KEYS).map(|k| [n(k), n(ROWS / KEYS)])),
        },
        Shape {
            name: "top-N",
            sql: "SELECT id, k FROM {B} ORDER BY id DESC LIMIT 3",
            path: PathCheck::Has(r#""order_by":[{"#),
            expected: rows((ROWS - 3..ROWS).map(|id| [n(id), n(id % KEYS)])),
        },
        Shape {
            name: "COUNT(DISTINCT)",
            sql: "SELECT COUNT(DISTINCT k) FROM {B}",
            path: PathCheck::Has(r#""distinct":true"#),
            expected: rows([[n(KEYS)]]),
        },
        Shape {
            name: "inner join",
            sql: "SELECT b.id, d.label FROM {B} b JOIN {D} d ON b.k = d.k \
                  WHERE MOD(b.id, 100000) = 1",
            path: PathCheck::JoinRows,
            expected: rows(
                (0..ROWS)
                    .filter(|id| id % 100_000 == 1)
                    .map(|id| [n(id), label(1)]),
            ),
        },
        Shape {
            name: "join + aggregate",
            sql: "SELECT d.label, COUNT(*) FROM {B} b JOIN {D} d ON b.k = d.k GROUP BY d.label",
            path: PathCheck::JoinSplit,
            expected: rows((0..DIM_KEYS).map(|k| [label(k), n(ROWS / KEYS)])),
        },
        Shape {
            name: "join + top-N",
            sql: "SELECT b.id, d.label FROM {B} b JOIN {D} d ON b.k = d.k \
                  ORDER BY b.id DESC LIMIT 3",
            path: PathCheck::JoinRows,
            expected: rows(
                (0..ROWS)
                    .rev()
                    .filter(|id| id % KEYS < DIM_KEYS)
                    .take(3)
                    .map(|id| [n(id), label(id % KEYS)]),
            ),
        },
        Shape {
            name: "left join",
            sql: "SELECT COUNT(*), COUNT(d.label) FROM {B} b LEFT JOIN {D} d ON b.k = d.k",
            path: PathCheck::JoinSplit,
            expected: rows([[n(ROWS), n(ROWS / 2)]]),
        },
        Shape {
            name: "join with a dimension that takes a share",
            sql: "SELECT COUNT(*), MAX(w.note) FROM {B} b JOIN {W} w ON b.id = w.id",
            path: PathCheck::JoinSplit,
            expected: rows([[n(WIDE_ROWS), payload(WIDE_ROWS - 1)]]),
        },
    ];

    let failures = case_failures(&shapes, timed_conn, |conn, shape| {
        let sql = shape
            .sql
            .replace("{B}", &vs_table(VS, "big"))
            .replace("{D}", &vs_table(VS, "dim"))
            .replace("{W}", &vs_table(VS, "wide"));
        let mut failures = Vec::new();
        let plan = explain_virtual_sql(conn, &sql);
        if !shape.path.holds(&sql, &plan) {
            failures.push(format!(
                "{}: must take {:?}: {plan}",
                shape.name, shape.path
            ));
        }
        let actual = sorted_rows(conn, &sql);
        if actual != shape.expected {
            failures.push(format!(
                "{}: got {actual:?}, expected {:?}",
                shape.name, shape.expected
            ));
        }
        failures
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
