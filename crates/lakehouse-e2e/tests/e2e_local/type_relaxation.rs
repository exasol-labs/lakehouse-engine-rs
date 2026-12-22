//! Iceberg type promotion E2E. The Spark fixture is authored by
//! `scripts/spark-fixtures/create_iceberg_type_promotion_fixture.sql`; ground truth in
//! `tests/common/type_promotion_fixtures.rs` must stay in lockstep with it. Iceberg Java does not
//! implement the `date` promotions, so `seed_date_promotion` authors those tables.

use crate::common::e2e_harness::*;
use crate::common::exasol_ws::ExaConn;
use crate::common::raw_parquet::get_fixture_object;
use crate::common::seed::{DatePromoLayout, DatePromoTable, E2E_NAMESPACE, seed_date_promotion};
use crate::common::stack::iceberg_catalog_url;
use crate::common::type_promotion_fixtures::{
    DECIMAL_DECIMAL_COLUMN, DECIMAL_DECIMAL_PRE_PROMOTION_PHYSICAL_TYPE, FLOAT_DOUBLE_COLUMN,
    FLOAT_DOUBLE_PRE_PROMOTION_PHYSICAL_TYPE, ICEBERG_TYPE_PROMOTION_TABLE, ID_COLUMN,
    INT_LONG_COLUMN, INT_LONG_PRE_PROMOTION_PHYSICAL_TYPE, NAMESPACE, POST_PROMOTION_ROWS,
    PRE_PROMOTION_ROWS, TypePromotionRow,
};
use crate::fixtures::{LAKEHOUSE_VS, lakehouse_vs, stack, vs_table};
use iceberg::spec::Transform;

use parquet::basic::ConvertedType;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::ColumnDescPtr;

fn find_column(schema: &parquet::schema::types::SchemaDescriptor, column: &str) -> ColumnDescPtr {
    schema
        .columns()
        .iter()
        .find(|c| c.name().eq_ignore_ascii_case(column))
        .unwrap_or_else(|| {
            let names: Vec<&str> = schema.columns().iter().map(|c| c.name()).collect();
            panic!("committed Parquet file must have a '{column}' column, got columns {names:?}")
        })
        .clone()
}

#[test]
fn e2e_type_promotion_pre_promotion_data_file_is_physically_narrow() {
    stack();

    let rt = runtime();

    let files = rt.block_on(resolve_fixture_files(
        NAMESPACE,
        ICEBERG_TYPE_PROMOTION_TABLE,
    ));
    assert_eq!(
        files.len(),
        2,
        "{ICEBERG_TYPE_PROMOTION_TABLE} must resolve exactly 2 data files (one written before \
         the promotions, one after), got {}: {files:?}",
        files.len()
    );

    let readers: Vec<(String, SerializedFileReader<bytes::Bytes>)> = files
        .iter()
        .map(|file| {
            let bytes = get_fixture_object(&file.path);
            let reader = SerializedFileReader::new(bytes)
                .unwrap_or_else(|e| panic!("open committed Parquet file {}: {e}", file.path));
            (file.path.clone(), reader)
        })
        .collect();

    let int_long_physical_types: Vec<(&String, parquet::basic::Type)> = readers
        .iter()
        .map(|(path, reader)| {
            let physical_type = find_column(
                reader.metadata().file_metadata().schema_descr(),
                INT_LONG_COLUMN,
            )
            .physical_type();
            (path, physical_type)
        })
        .collect();

    let pre_promotion_index = int_long_physical_types
        .iter()
        .position(|(_, physical_type)| *physical_type == parquet::basic::Type::INT32)
        .unwrap_or_else(|| {
            panic!(
                "exactly one of the 2 committed data files must carry '{INT_LONG_COLUMN}' as \
                 physical INT32 (the pre-promotion encoding); got physical types \
                 {int_long_physical_types:?}"
            )
        });
    let (pre_promotion_path, pre_promotion_reader) = &readers[pre_promotion_index];

    let schema_descr = pre_promotion_reader
        .metadata()
        .file_metadata()
        .schema_descr();

    let int_long_col = find_column(schema_descr, INT_LONG_COLUMN);
    assert_eq!(
        int_long_col.physical_type().to_string(),
        INT_LONG_PRE_PROMOTION_PHYSICAL_TYPE,
        "fixture guard: pre-promotion file {pre_promotion_path}'s '{INT_LONG_COLUMN}' column \
         must still be physically {INT_LONG_PRE_PROMOTION_PHYSICAL_TYPE}, got {:?}",
        int_long_col.physical_type()
    );

    let float_double_col = find_column(schema_descr, FLOAT_DOUBLE_COLUMN);
    assert_eq!(
        float_double_col.physical_type().to_string(),
        FLOAT_DOUBLE_PRE_PROMOTION_PHYSICAL_TYPE,
        "fixture guard: pre-promotion file {pre_promotion_path}'s '{FLOAT_DOUBLE_COLUMN}' \
         column must still be physically {FLOAT_DOUBLE_PRE_PROMOTION_PHYSICAL_TYPE}, got {:?}",
        float_double_col.physical_type()
    );

    let decimal_col = find_column(schema_descr, DECIMAL_DECIMAL_COLUMN);
    assert_eq!(
        decimal_col.physical_type().to_string(),
        DECIMAL_DECIMAL_PRE_PROMOTION_PHYSICAL_TYPE,
        "fixture guard: pre-promotion file {pre_promotion_path}'s '{DECIMAL_DECIMAL_COLUMN}' \
         column must still be physically {DECIMAL_DECIMAL_PRE_PROMOTION_PHYSICAL_TYPE} — Iceberg \
         encodes a decimal of precision <= 18 as physical INT64, never \
         FIXED_LEN_BYTE_ARRAY — got {:?}",
        decimal_col.physical_type()
    );
    assert_eq!(
        decimal_col.converted_type(),
        ConvertedType::DECIMAL,
        "fixture guard: pre-promotion file {pre_promotion_path}'s '{DECIMAL_DECIMAL_COLUMN}' \
         column must carry the DECIMAL converted-type annotation, got {:?}",
        decimal_col.converted_type()
    );
    assert_eq!(
        decimal_col.type_precision(),
        10,
        "fixture guard: pre-promotion file {pre_promotion_path}'s '{DECIMAL_DECIMAL_COLUMN}' \
         column must carry DECIMAL(10,2) precision 10, got {}",
        decimal_col.type_precision()
    );
    assert_eq!(
        decimal_col.type_scale(),
        2,
        "fixture guard: pre-promotion file {pre_promotion_path}'s '{DECIMAL_DECIMAL_COLUMN}' \
         column must carry DECIMAL(10,2) scale 2, got {}",
        decimal_col.type_scale()
    );
}

#[test]
fn iceberg_type_promotion_returns_both_layouts_at_the_promoted_types() {
    lakehouse_vs();
    let mut conn = exa_conn();

    let sql = format!(
        "SELECT {ID_COLUMN}, {INT_LONG_COLUMN}, {FLOAT_DOUBLE_COLUMN}, {DECIMAL_DECIMAL_COLUMN} \
         FROM {} ORDER BY {ID_COLUMN}",
        vs_table(LAKEHOUSE_VS, ICEBERG_TYPE_PROMOTION_TABLE)
    );
    let cols = conn.query_columns(&sql);

    let expected_rows: Vec<&TypePromotionRow> = PRE_PROMOTION_ROWS
        .iter()
        .chain(POST_PROMOTION_ROWS.iter())
        .collect();

    assert_eq!(
        cols.len(),
        4,
        "SELECT {ID_COLUMN}, {INT_LONG_COLUMN}, {FLOAT_DOUBLE_COLUMN}, \
         {DECIMAL_DECIMAL_COLUMN} must return exactly 4 columns, got {}: {cols:?}",
        cols.len()
    );
    let ids = &cols[0];
    assert_eq!(
        ids.len(),
        expected_rows.len(),
        "{ICEBERG_TYPE_PROMOTION_TABLE} must return all {} rows across both the \
         pre- and post-promotion data files, got {}",
        expected_rows.len(),
        ids.len()
    );

    for (row_index, expected) in expected_rows.iter().enumerate() {
        let id = parse_int(&ids[row_index]);
        assert_eq!(
            id, expected.id,
            "row {row_index}: expected {ID_COLUMN} {}, got {id} (ORDER BY {ID_COLUMN} must \
             preserve insertion order across both data files)",
            expected.id
        );

        let int_long = parse_int(&cols[1][row_index]);
        assert_eq!(
            int_long, expected.int_long,
            "row {row_index} (id {}): expected {INT_LONG_COLUMN} = {}, got {int_long} — a \
             32-bit-width read would have failed or wrapped this value",
            expected.id, expected.int_long
        );

        let float_double = parse_numeric(&cols[2][row_index]);
        assert!(
            (float_double - expected.float_double).abs() < 1e-9,
            "row {row_index} (id {}): expected {FLOAT_DOUBLE_COLUMN} = {}, got {float_double}",
            expected.id,
            expected.float_double
        );

        let decimal_decimal = value_to_string(&cols[3][row_index]);
        assert_eq!(
            decimal_decimal, expected.decimal_decimal,
            "row {row_index} (id {}): expected {DECIMAL_DECIMAL_COLUMN} = {}, got \
             {decimal_decimal}",
            expected.id, expected.decimal_decimal
        );
    }
}

const DATE_PROMO_VS: &str = "DATE_PROMO_VS";

/// Seeds `tables` and creates a virtual schema over them.
fn date_promotion_vs(tables: &[DatePromoTable]) -> ExaConn {
    stack();
    for table in tables {
        runtime()
            .block_on(seed_date_promotion(
                &iceberg_catalog_url(),
                "s3://warehouse/",
                table,
            ))
            .unwrap_or_else(|e| panic!("seed {}: {e:#}", table.name));
    }
    let mut conn = exa_conn();
    create_virtual_schema(
        &mut conn,
        &VsProps::new(DATE_PROMO_VS, E2E_NAMESPACE).with_parallelism_factor(1),
    );
    conn
}

/// The ids whose files the scan of `sql` reads.
fn planned_file_ids(conn: &mut ExaConn, sql: &str) -> Vec<String> {
    let plan = explain_virtual_sql(conn, sql);
    (1..=5)
        .map(|id| id.to_string())
        .filter(|id| plan.contains(&format!("date-promo-{id}-")))
        .collect()
}

/// 1969-12-31, 2024-01-15, and NULL, as ids 1 to 3. Ids 4 and 5 are written after the promotion.
const PROMOTED_DAYS: &[Option<i32>] = &[Some(-1), Some(19_737), None];

/// Scenario: A date column promoted to timestamp or timestamp_ns reads its rows and prunes its files
/// Scenario: A promoted date member renders each file's stored value
#[test]
fn a_date_promoted_to_timestamp_or_timestamp_ns_reads_its_rows_and_prunes_its_files() {
    let tables = [
        DatePromoTable {
            name: "date_promo_old_manifest",
            pre_days: PROMOTED_DAYS,
            layout: DatePromoLayout::OldManifest,
        },
        DatePromoTable {
            name: "date_promo_rewritten_manifest",
            pre_days: PROMOTED_DAYS,
            layout: DatePromoLayout::RewrittenManifest,
        },
    ];
    let mut conn = date_promotion_vs(&tables);
    // (filter over a promoted column, the ids it keeps, the ids whose files the scan still reads)
    let filters: &[(&str, &[&str], &[&str])] = &[
        ("{c} = TIMESTAMP '2024-01-15 00:00:00'", &["2"], &["2"]),
        (
            "{c} > TIMESTAMP '2024-01-15 00:00:00'",
            &["4", "5"],
            &["4", "5"],
        ),
        (
            "{c} >= TIMESTAMP '2024-01-15 00:00:00'",
            &["2", "4", "5"],
            &["2", "4", "5"],
        ),
        ("{c} < TIMESTAMP '2024-01-15 00:00:00'", &["1"], &["1"]),
        (
            "{c} IN (TIMESTAMP '1969-12-31 00:00:00', TIMESTAMP '2024-01-15 00:00:00')",
            &["1", "2"],
            &["1", "2"],
        ),
        ("{c} IS NULL", &["3"], &["3"]),
        (
            "CAST({c} AS DATE) = DATE '2024-01-15'",
            &["2", "4"],
            &["1", "2", "3", "4", "5"],
        ),
    ];

    for DatePromoTable { name, .. } in &tables {
        let table = vs_table(DATE_PROMO_VS, name);
        let instants = [
            Some("1969-12-31 00:00:00.000000"),
            Some("2024-01-15 00:00:00.000000"),
            None,
            Some("2024-01-15 12:34:56.123456"),
            Some("2024-06-01 00:00:00.000000"),
        ];
        let text = |value: &str| format!("TO_CHAR({value}, 'YYYY-MM-DD HH24:MI:SS.FF6')");
        assert_text_columns(
            &mut conn,
            &format!(
                "SELECT {}, {} FROM {table} ORDER BY id",
                text("d_ts"),
                text("d_ns")
            ),
            &[instants, instants],
        );
        assert_text_columns(
            &mut conn,
            &format!("SELECT s FROM {table} ORDER BY id"),
            &[[
                Some(r#"{"d":"1969-12-31"}"#),
                Some(r#"{"d":"2024-01-15"}"#),
                Some(r#"{"d":null}"#),
                Some(r#"{"d":"2024-01-15T12:34:56.123456"}"#),
                Some(r#"{"d":"2024-06-01T00:00:00"}"#),
            ]],
        );
        for column in ["d_ts", "d_ns"] {
            assert_text_columns(
                &mut conn,
                &format!(
                    "SELECT {}, {} FROM {table}",
                    text(&format!("MIN({column})")),
                    text(&format!("MAX({column})"))
                ),
                &[[instants[0]], [instants[4]]],
            );
        }

        let cases: Vec<_> = ["d_ts", "d_ns"]
            .iter()
            .flat_map(|column| filters.iter().map(move |filter| (column, filter)))
            .collect();
        let failures = case_failures(&cases, exa_conn, |conn, (column, (filter, ids, read))| {
            let filter = filter.replace("{c}", column);
            let sql = format!("SELECT id FROM {table} WHERE {filter} ORDER BY id");
            let kept: Vec<String> = conn
                .query_columns(&sql)
                .first()
                .map(|ids| ids.iter().map(value_to_string).collect())
                .unwrap_or_default();
            let planned = planned_file_ids(conn, &sql);
            (kept != *ids || planned != *read)
                .then(|| format!("{sql}: kept {kept:?}, read the files of {planned:?}"))
        });
        assert!(failures.is_empty(), "{failures:#?}");
    }
}

/// Scenario: A date outside the timestamp_ns range fails the query that reads it
#[test]
fn a_date_outside_the_timestamp_ns_range_fails_the_query_that_reads_it() {
    // 9999-12-31.
    const FAR_FUTURE: &[Option<i32>] = &[Some(2_932_896)];
    let mut conn = date_promotion_vs(&[
        DatePromoTable {
            name: "date_promo_range",
            pre_days: FAR_FUTURE,
            layout: DatePromoLayout::OldManifest,
        },
        DatePromoTable {
            name: "date_promo_range_rewritten",
            pre_days: FAR_FUTURE,
            layout: DatePromoLayout::RewrittenManifest,
        },
        DatePromoTable {
            name: "date_promo_range_edges",
            // The first and the last midnight `timestamp_ns` holds.
            pre_days: &[Some(-106_751), Some(106_751)],
            layout: DatePromoLayout::OldManifest,
        },
    ]);

    let edges = vs_table(DATE_PROMO_VS, "date_promo_range_edges");
    assert_text_columns(
        &mut conn,
        &format!(
            "SELECT TO_CHAR(d_ns, 'YYYY-MM-DD HH24:MI:SS') FROM {edges} WHERE id <= 2 ORDER BY id"
        ),
        &[[Some("1677-09-22 00:00:00"), Some("2262-04-11 00:00:00")]],
    );
    let table = vs_table(DATE_PROMO_VS, "date_promo_range");
    assert_text_columns(
        &mut conn,
        &format!("SELECT TO_CHAR(d_ts, 'YYYY-MM-DD') FROM {table} ORDER BY id"),
        &[[Some("9999-12-31"), Some("2024-01-15"), Some("2024-06-01")]],
    );
    assert_query_fails(
        &mut conn,
        &format!("SELECT d_ns FROM {table}"),
        &["'d_ns'", "2932896", "Timestamp(ns)"],
    );
    assert_query_fails(
        &mut conn,
        &format!("SELECT id FROM {table} WHERE d_ns > TIMESTAMP '2024-03-01 00:00:00'"),
        &["d_ns", "2932896", "out of range for timestamp_ns"],
    );

    let rewritten = vs_table(DATE_PROMO_VS, "date_promo_range_rewritten");
    assert_query_fails(
        &mut conn,
        &format!("SELECT id FROM {rewritten}"),
        &["2932896", "out of range for timestamp_ns"],
    );
}

/// Scenario: A date column promoted under an identity partition field is refused when its old files are read
#[test]
fn a_date_promoted_under_an_identity_partition_is_refused_when_its_old_files_are_read() {
    const NAME: &str = "date_promo_identity";
    let mut conn = date_promotion_vs(&[DatePromoTable {
        name: NAME,
        pre_days: PROMOTED_DAYS,
        layout: DatePromoLayout::Partitioned(Transform::Identity),
    }]);
    let table = vs_table(DATE_PROMO_VS, NAME);

    for filter in [
        "",
        "WHERE d_ts = TIMESTAMP '2024-01-15 00:00:00'",
        "WHERE d_ts < TIMESTAMP '2024-01-15 00:00:00'",
        "WHERE d_ts IN (TIMESTAMP '2024-01-15 00:00:00', TIMESTAMP '1969-12-31 00:00:00')",
    ] {
        assert_query_fails(
            &mut conn,
            &format!("SELECT id FROM {table} {filter}"),
            &[NAME, "'d_ts'", "identity partition value"],
        );
    }
    assert_text_columns(
        &mut conn,
        &format!("SELECT id FROM {table} WHERE id >= 4 ORDER BY id"),
        &[[Some("4"), Some("5")]],
    );
}

/// Scenario: A filter on a date column promoted under a bucket partition field keeps every matching row
#[test]
fn a_filter_on_a_date_promoted_under_a_bucket_partition_keeps_every_matching_row() {
    const NAME: &str = "date_promo_bucket";
    let mut conn = date_promotion_vs(&[DatePromoTable {
        name: NAME,
        pre_days: PROMOTED_DAYS,
        layout: DatePromoLayout::Partitioned(Transform::Bucket(1024)),
    }]);
    let table = vs_table(DATE_PROMO_VS, NAME);

    let equal = format!("SELECT id FROM {table} WHERE d_ts = TIMESTAMP '2024-01-15 00:00:00'");
    assert_text_columns(&mut conn, &equal, &[[Some("2")]]);
    assert_eq!(
        planned_file_ids(&mut conn, &equal),
        ["1", "2", "3", "4", "5"]
    );
    let by_id = format!("SELECT id FROM {table} WHERE id >= 4");
    assert_eq!(planned_file_ids(&mut conn, &by_id), ["4", "5"]);
    assert_text_columns(
        &mut conn,
        &format!(
            "SELECT id FROM {table} WHERE d_ts IN (TIMESTAMP '1969-12-31 00:00:00', \
             TIMESTAMP '2024-06-01 00:00:00') ORDER BY id"
        ),
        &[[Some("1"), Some("5")]],
    );
}
