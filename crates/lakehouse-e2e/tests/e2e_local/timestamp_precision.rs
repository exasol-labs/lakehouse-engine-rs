//! Seeded values (`.000001`, `.000002`, `.123456`, `.123457`) stay distinct at microsecond and
//! collapse pairwise at millisecond precision. The rendered fractional digit count is never
//! asserted: a `TIMESTAMP` renders through `NLS_TIMESTAMP_FORMAT`, not its declared precision.

use crate::common::e2e_harness::*;
use crate::common::exasol_ws::ExaConn;
use crate::common::seed::{
    E2E_ALL_TYPES_TABLE, E2E_TSPRECISION_NAMESPACE, E2E_TSPRECISION_TABLE, E2E_TSUNIT_KEYS_TABLE,
    E2E_TSUNIT_TABLE, TSPRECISION_COL_TS, TSPRECISION_COL_TS_NS, TSPRECISION_COL_TSTZ,
    TSPRECISION_MICROS, TSPRECISION_NANOS, seed_timestamp_precision_probe,
    seed_timestamp_unit_tables,
};
use crate::common::stack::iceberg_catalog_url;
use crate::common::timestamp_precision::{
    ExpectedTimestampPrecision, engine_honors_declared_precision, expected_timestamp_precision,
    live_engine_version,
};
use crate::fixtures::{
    LAKEHOUSE_VS, assert_pushed_to_scan_udf, emits_clause, lakehouse_vs, stack, vs_table,
};
use std::sync::OnceLock;

const VS_NAME: &str = "TS_PRECISION_VS";

const NANOSECOND_TIMESTAMP_FORMAT: &str = "YYYY-MM-DD HH24:MI:SS.FF9";

static SETUP_DONE: OnceLock<()> = OnceLock::new();

fn setup() {
    SETUP_DONE.get_or_init(|| {
        stack();
        runtime()
            .block_on(seed_timestamp_precision_probe(
                &iceberg_catalog_url(),
                "s3://warehouse/",
            ))
            .expect("seed timestamp-precision probe table");
        runtime()
            .block_on(seed_timestamp_unit_tables(
                &iceberg_catalog_url(),
                "s3://warehouse/",
            ))
            .expect("seed timestamp-unit tables");
        let mut conn = exa_conn();
        create_virtual_schema(&mut conn, &VsProps::new(VS_NAME, E2E_TSPRECISION_NAMESPACE));
        // The oracle is a native copy of both unit tables, so a join compares native to native.
        conn.execute(&format!("CREATE SCHEMA IF NOT EXISTS {UNIT_ORACLE}"));
        for table in [E2E_TSUNIT_TABLE, E2E_TSUNIT_KEYS_TABLE] {
            conn.execute(&format!(
                "CREATE OR REPLACE TABLE {} AS SELECT * FROM {}",
                vs_table(UNIT_ORACLE, table),
                vs_table(VS_NAME, table)
            ));
        }
    });
}

const UNIT_ORACLE: &str = "TS_UNIT_ORACLE";

/// `query` names the schema of the unit tables `{T}`: the virtual schema, then the oracle.
fn unit_table_mismatches(cases: &[NativeCase]) -> Vec<String> {
    case_failures(cases, exa_conn, |conn, (query, path, expect)| {
        native_copy_mismatch(conn, VS_NAME, UNIT_ORACLE, query, *path, *expect)
    })
}

fn assert_unit_cases_match(what: &str, cases: &[NativeCase]) {
    let failures = unit_table_mismatches(cases);
    assert!(
        failures.is_empty(),
        "{} of {} {what} cases differ from native Exasol:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/// `predicate` as a filter, under NOT, and as a select item, each over the unit probe.
fn in_three_positions(predicate: &str) -> [String; 3] {
    [
        format!("SELECT ID FROM {{T}}.TS_UNIT_PROBE WHERE {predicate}"),
        format!("SELECT ID FROM {{T}}.TS_UNIT_PROBE WHERE NOT ({predicate})"),
        format!("SELECT ID, {predicate} FROM {{T}}.TS_UNIT_PROBE"),
    ]
}

/// The scan's exact nanosecond count of an operand, which only the count comparison and the
/// time differences render.
const NANOSECOND_COUNT: &str = "AS BIGINT) AS DECIMAL(19,0))";

/// `predicate` as a filter over the unit probe.
fn unit_filter(predicate: &str) -> String {
    format!("SELECT ID FROM {{T}}.TS_UNIT_PROBE WHERE {predicate}")
}

/// The renderer tests cover each operator against each unit. These cases cover each operand kind
/// against native Exasol over the fixture's sentinel, limit, and NULL rows.
/// Scenario: Operands without nanoseconds meet at the finer unit
#[test]
fn operands_without_nanoseconds_meet_at_the_finer_unit_like_native() {
    setup();
    let nanosecond = engine_honors_declared_precision(&mut exa_conn());
    let finer = PathCheck::Has("AS TIMESTAMP(6))");
    let mut cases: Vec<NativeCase> = in_three_positions("TS < D")
        .map(|query| (query, finer, Expect::Rows))
        .into();
    // Exasol 8 sends the literal with 3 digits, and native compares the column's milliseconds: a
    // documented difference (docs/semantic-differences.md, "Timestamp columns compared on Exasol 8").
    if nanosecond {
        for predicate in [
            "TS IN (D, TIMESTAMP '9999-12-31 23:59:59.999999')",
            "TS BETWEEN D AND TIMESTAMP '9999-12-31 23:59:59.999999'",
        ] {
            cases.push((unit_filter(predicate), finer, Expect::Rows));
        }
    }
    // Exasol 8 declares the branch TIMESTAMP(3), so it narrows in the scan.
    let branch = if nanosecond {
        finer
    } else {
        PathCheck::Has("AS TIMESTAMP(3))")
    };
    cases.push((
        unit_filter("COALESCE(TS, D) <> TIMESTAMP '2000-01-01 00:00:00'"),
        branch,
        Expect::Rows,
    ));
    assert_unit_cases_match("finer-unit", &cases);
}

/// Scenario: A nanosecond operand compares with a coarser operand as exact counts
/// Scenario: A comparison reads each column's unit from its source type
/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
#[test]
fn nanosecond_comparisons_match_a_native_copy() {
    setup();
    let counts = PathCheck::Has(NANOSECOND_COUNT);
    let mut cases: Vec<NativeCase> = in_three_positions("TS_NS < TS")
        .map(|query| (query, counts, Expect::Rows))
        .into();
    for predicate in [
        "TS_NS >= D",
        "TS_NS < TIMESTAMP '9999-12-31 00:00:00'",
        "TS_NS > TIMESTAMP '1000-01-01 00:00:00.5'",
        "TS_NS IN (TS, TIMESTAMP '9999-12-31 00:00:00')",
        "NOT (TS_NS BETWEEN D AND TS)",
    ] {
        cases.push((unit_filter(predicate), counts, Expect::Rows));
    }
    // DATE_TRUNC floors a nanosecond value to microseconds, which span Exasol's whole range. Exasol 8
    // compares the column's milliseconds, a documented difference for a value below the millisecond.
    if engine_honors_declared_precision(&mut exa_conn()) {
        cases.push((
            unit_filter("DATE_TRUNC('day', TS_NS) < TS_NS"),
            counts,
            Expect::Rows,
        ));
    }
    let direct = PathCheck::Lacks(NANOSECOND_COUNT);
    cases.extend([
        // A literal inside the range compares in nanoseconds, so statistics still prune.
        (
            unit_filter("TS_NS > TIMESTAMP '2024-01-01 12:00:00.5'"),
            direct,
            Expect::Rows,
        ),
        // Its microsecond result meets a DATE at the finer unit, without counts.
        (unit_filter("DATE_TRUNC('month', TS_NS) = D"), direct, Expect::Rows),
        (
            "SELECT ID, TO_CHAR(DATE_TRUNC('day', TS_NS), 'YYYY-MM-DD HH24:MI:SS.FF9') FROM {T}.TS_UNIT_PROBE"
                .to_string(),
            PathCheck::Unchecked,
            Expect::Rows,
        ),
    ]);
    assert_unit_cases_match("nanosecond comparison", &cases);
}

/// Scenario: A nanosecond operand compares with a coarser operand as exact counts
#[test]
fn a_join_on_microsecond_and_nanosecond_keys_matches_native() {
    setup();
    let mut cases: Vec<NativeCase> = Vec::new();
    for join in ["JOIN", "LEFT JOIN"] {
        for key in ["TS", "D"] {
            cases.push((
                format!(
                    "SELECT p.ID, k.ID FROM {{T}}.TS_UNIT_PROBE p {join} {{T}}.TS_UNIT_KEYS k \
                     ON p.TS_NS = k.{key}"
                ),
                PathCheck::Has(NANOSECOND_COUNT),
                Expect::Rows,
            ));
        }
    }
    assert_unit_cases_match("join", &cases);
}

/// Scenario: A branch form that mixes nanoseconds with a coarser value runs in Exasol
#[test]
fn branch_forms_mixing_nanoseconds_run_in_exasol_like_native() {
    setup();
    let mut conn = exa_conn();
    // Exasol 8 declares every column with 3 digits, so the branches narrow in the scan.
    let nanosecond = engine_honors_declared_precision(&mut conn);
    let mut cases: Vec<NativeCase> = Vec::new();
    // The scan computes an expression only as a projected `expr` or as its `filter`.
    let path = |marker| {
        if nanosecond {
            PathCheck::Lacks(marker)
        } else {
            PathCheck::Has(marker)
        }
    };
    // Each form in one position: a select item the scan would project, or a filter.
    for (form, in_filter) in [
        ("GREATEST(TS, TS_NS)", false),
        ("LEAST(D, TS_NS)", true),
        ("COALESCE(TS, TS_NS)", false),
        ("CASE WHEN ID > 3 THEN TS ELSE TS_NS END", true),
    ] {
        cases.push(match in_filter {
            true => (
                unit_filter(&format!("{form} > TIMESTAMP '2024-01-01 00:00:00'")),
                path("\"filter\""),
                Expect::Rows,
            ),
            false => (
                format!("SELECT ID, {form} FROM {{T}}.TS_UNIT_PROBE"),
                path("\"expr\""),
                Expect::Rows,
            ),
        });
    }
    // A coarser literal inside the range has an exact nanosecond form.
    cases.extend([
        (
            "SELECT ID, COALESCE(TS_NS, TIMESTAMP '2020-01-01 00:00:00') FROM {T}.TS_UNIT_PROBE"
                .to_string(),
            PathCheck::Has("\"expr\""),
            Expect::Rows,
        ),
        (
            unit_filter("GREATEST(TS_NS, DATE '2020-01-01') > TIMESTAMP '2024-01-01 00:00:00'"),
            PathCheck::Has("\"filter\""),
            Expect::Rows,
        ),
        (
            "SELECT ID, LEAST(TS_NS, DATE '9999-12-31') FROM {T}.TS_UNIT_PROBE".to_string(),
            path("\"expr\""),
            Expect::Rows,
        ),
    ]);
    if nanosecond {
        // A literal of more than 6 digits outside the range has no nanosecond form.
        cases.push((
            "SELECT ID, COALESCE(TS_NS, TIMESTAMP '9999-12-31 00:00:00.500000001') FROM {T}.TS_UNIT_PROBE"
                .to_string(),
            PathCheck::Lacks("\"expr\""),
            Expect::Rows,
        ));
        cases.push((
            "SELECT ID, ADD_DAYS(TIMESTAMP '9999-12-30 00:00:00.000000001', -ID) FROM {T}.TS_UNIT_PROBE"
                .to_string(),
            PathCheck::Lacks("\"expr\""),
            Expect::Rows,
        ));
        // Exasol folds a constant FF9 parse into such a literal.
        cases.push((
            "SELECT ID, TO_TIMESTAMP('2300-01-01 00:00:00.000000001', 'YYYY-MM-DD HH24:MI:SS.FF9') \
             FROM {T}.TS_UNIT_PROBE"
                .to_string(),
            PathCheck::Lacks("\"expr\""),
            Expect::Rows,
        ));
    }
    assert_unit_cases_match("branch form", &cases);
}

/// Scenario: A CAST to more fractional digits changes only the declared type
#[test]
fn a_widening_cast_keeps_the_values_unit_like_native() {
    setup();
    let mut conn = exa_conn();
    // Exasol 8 parses no TIMESTAMP precision.
    if !engine_honors_declared_precision(&mut conn) {
        return;
    }
    let mut cases: Vec<NativeCase> = Vec::new();
    for cast in ["CAST(TS AS TIMESTAMP(9))", "CAST(D AS TIMESTAMP(9))"] {
        cases.extend([
            (
                format!("SELECT ID, TO_CHAR({cast}, 'YYYY-MM-DD HH24:MI:SS.FF9') FROM {{T}}.TS_UNIT_PROBE"),
                PathCheck::Unchecked,
                Expect::Rows,
            ),
            (
                format!("SELECT ID FROM {{T}}.TS_UNIT_PROBE WHERE {cast} < TS_NS"),
                PathCheck::Has(NANOSECOND_COUNT),
                Expect::Rows,
            ),
            (
                format!(
                    "SELECT ID FROM {{T}}.TS_UNIT_PROBE WHERE {cast} >= TIMESTAMP '0001-01-01 00:00:00'"
                ),
                PathCheck::Has("AS TIMESTAMP("),
                Expect::Rows,
            ),
        ]);
    }
    assert_unit_cases_match("widening cast", &cases);
}

/// Scenario: The scan reads a TO_TIMESTAMP string as Exasol does
/// Scenario: A comparison over a result with more than 6 fractional digits runs in the scan
#[test]
fn a_nanosecond_parse_outside_the_arrow_range_runs_in_exasol_like_native() {
    setup();
    // FF9 parses to a TIMESTAMP(9) only where Exasol honors the declared precision.
    if !engine_honors_declared_precision(&mut exa_conn()) {
        return;
    }
    // The text depends on ID, so Exasol cannot fold the parse into a literal.
    let parse = "TO_TIMESTAMP(CASE WHEN ID > 0 THEN '2300-01-01 00:00:00.000000001' END, \
                 'YYYY-MM-DD HH24:MI:SS.FF9')";
    let cases = [
        (
            format!("SELECT ID, {parse} FROM {{T}}.TS_UNIT_PROBE"),
            PathCheck::Lacks("vs_to_timestamp"),
            Expect::Rows,
        ),
        (
            format!("SELECT ID FROM {{T}}.TS_UNIT_PROBE WHERE {parse} > TS_NS"),
            PathCheck::Has("vs_to_timestamp_ns_count"),
            Expect::Rows,
        ),
    ];
    assert_unit_cases_match("nanosecond parse", &cases);
}

fn served_table() -> String {
    E2E_TSPRECISION_TABLE.to_uppercase()
}

/// Clamped at six: the seeded values carry no finer digit.
fn retained_at(micros: i64, precision: u32) -> i64 {
    let step = 10i64.pow(6 - precision.min(6));
    micros.div_euclid(step) * step
}

/// The WebSocket protocol renders six fractional digits whatever the declared precision.
fn rendered(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros)
        .unwrap_or_else(|| panic!("seeded value {micros} must be a valid instant"))
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string()
}

fn rendered_column(column: &[serde_json::Value], name: &str) -> Vec<String> {
    column
        .iter()
        .map(|value| {
            value
                .as_str()
                .unwrap_or_else(|| panic!("{name} must render as a string, got {value:?}"))
                .to_string()
        })
        .collect()
}

fn without_trailing_fraction_zeros(values: Vec<String>) -> Vec<String> {
    values
        .into_iter()
        .map(|value| match value.split_once('.') {
            Some((instant, fraction)) => match fraction.trim_end_matches('0') {
                "" => instant.to_string(),
                kept => format!("{instant}.{kept}"),
            },
            None => value,
        })
        .collect()
}

fn accepts_every_cast_precision(conn: &mut ExaConn) -> bool {
    if engine_honors_declared_precision(conn) {
        return true;
    }
    eprintln!(
        "engine {} rejects a TIMESTAMP(p) CAST target outside {{3, 6}} as `0A000 Feature not \
         supported` (decision-log.md [C3]) — this width is not measurable on this leg",
        live_engine_version(conn)
    );
    false
}

fn assert_emits_declares(conn: &mut ExaConn, query_sql: &str, expected: &str) -> String {
    let pushdown_sql = isolated_pushdown_statement(conn, query_sql);
    let emits = emits_clause(&pushdown_sql);
    assert!(
        emits.contains(expected),
        "the scan must declare {expected} in its EMITS clause, got {emits}. Neither cause is an \
         SLC rejection of the Arrow unit: either this build stripped `fractionalSecondsPrecision` \
         from the pushdown echo (decision-log.md [C2]), or it rejected the `TIMESTAMP(p)` CAST \
         target as `0A000 Feature not supported` ([C3]).\ngenerated SQL: {pushdown_sql}"
    );
    pushdown_sql
}

/// Scenario: A timestamp filter compares at full precision
/// Scenario: A TIMESTAMP(p) column declaration serializes fractionalSecondsPrecision
#[test]
fn iceberg_microsecond_timestamps_round_trip_at_the_declared_precision() {
    setup();
    let mut conn = exa_conn();
    let table = served_table();
    let qualified = format!("{VS_NAME}.{table}");

    let expected = expected_timestamp_precision(&mut conn);
    let ts_column = TSPRECISION_COL_TS.to_uppercase();
    let tstz_column = TSPRECISION_COL_TSTZ.to_uppercase();

    for column in [&ts_column, &tstz_column] {
        let declared = declared_type(&mut conn, VS_NAME, &table, column);
        assert_eq!(
            declared, expected.declared_column_type,
            "{column} must be declared {} on this engine, got {declared}",
            expected.declared_column_type
        );
    }

    let precision = expected.retained_fractional_digits;
    let expected_rendered: Vec<String> = TSPRECISION_MICROS
        .iter()
        .map(|&micros| rendered(retained_at(micros, precision)))
        .collect();

    let projection_sql = format!("SELECT ID, {ts_column} FROM {qualified} ORDER BY ID");
    let projected = conn.query_columns(&projection_sql);
    let actual_rendered = rendered_column(&projected[1], &ts_column);
    assert_eq!(
        actual_rendered, expected_rendered,
        "{ts_column} must round-trip every seeded value at {} — a value truncated further \
         means the declared precision never reached the scan output",
        expected.declared_column_type
    );
    assert_pushed_to_scan_udf(&mut conn, &projection_sql, "the timestamp projection");

    for column in [&ts_column, &tstz_column] {
        let distinct_sql = format!("SELECT COUNT(DISTINCT {column}) FROM {qualified}");
        let distinct_count = conn.query_scalar_i64(&distinct_sql);
        assert_eq!(
            distinct_count, expected.distinct_count,
            "COUNT(DISTINCT {column}) must be {} at {} — the seeded \
             .000001/.000002/.123456/.123457 values collapse pairwise below microsecond precision",
            expected.distinct_count, expected.declared_column_type
        );
        assert_pushed_to_scan_udf(
            &mut conn,
            &distinct_sql,
            &format!("COUNT(DISTINCT {column})"),
        );
    }

    if engine_honors_declared_precision(&mut conn) {
        assert_filters_match_native_copy(
            &mut conn,
            &qualified,
            "TS, TSTZ, TS_NS",
            &[
                "TS < TIMESTAMP '2024-01-01 00:00:00.000001001'",
                "TS = TIMESTAMP '2024-01-01 00:00:00.000001001'",
                "TS <= TIMESTAMP '2024-01-01 00:00:00.123456999'",
                "TS > TIMESTAMP '2024-01-01 00:00:00.123456001'",
                "TSTZ < TIMESTAMP '2024-01-01 00:00:00.000001001'",
                "TS_NS = TIMESTAMP '2024-01-01 00:00:00.000000001'",
                "TS_NS < TIMESTAMP '2024-01-01 00:00:00.000000002'",
            ],
        );
    }
}

fn qualified_probe() -> String {
    format!("{VS_NAME}.{}", served_table())
}

fn cast_projection_sql(column: &str, target: &str) -> String {
    format!(
        "SELECT ID, CAST({column} AS {target}) FROM {} ORDER BY ID",
        qualified_probe()
    )
}

fn rendered_nanos(nanos: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(nanos)
        .format("%Y-%m-%d %H:%M:%S%.9f")
        .to_string()
}

/// Scenario: Projected CAST expression preserves the declared TIMESTAMP fractional-seconds precision in its EMITS type
#[test]
fn cast_to_timestamp9_emits_nanoseconds_and_keeps_every_seeded_digit() {
    setup();
    let mut conn = exa_conn();
    if !accepts_every_cast_precision(&mut conn) {
        return;
    }
    // The seeded instants differ in the ninth digit, which the default six-digit render drops.
    conn.execute(&format!(
        "ALTER SESSION SET NLS_TIMESTAMP_FORMAT='{NANOSECOND_TIMESTAMP_FORMAT}'"
    ));

    let target = ExpectedTimestampPrecision::NANOSECOND.declared_column_type;
    let ts_ns_column = TSPRECISION_COL_TS_NS.to_uppercase();
    let projection_sql = cast_projection_sql(&ts_ns_column, target);

    assert_emits_declares(&mut conn, &projection_sql, target);

    let projected = conn.query_columns(&projection_sql);
    let actual = without_trailing_fraction_zeros(rendered_column(&projected[1], target));
    let want = without_trailing_fraction_zeros(
        TSPRECISION_NANOS
            .iter()
            .copied()
            .map(rendered_nanos)
            .collect(),
    );
    assert_eq!(
        actual, want,
        "every seeded value must survive a {target} emit unchanged; a differing value means the \
         nanosecond Arrow unit lost digits at the emit boundary, not that the SLC rejected it"
    );
    assert_pushed_to_scan_udf(
        &mut conn,
        &projection_sql,
        "the TIMESTAMP(9) cast projection",
    );

    // NANOSECOND.distinct_count describes the TSPRECISION_MICROS fixture, not this one.
    let distinct_sql = format!(
        "SELECT COUNT(DISTINCT CAST({ts_ns_column} AS {target})) FROM {}",
        qualified_probe()
    );
    assert_eq!(
        conn.query_scalar_i64(&distinct_sql),
        2,
        "COUNT(DISTINCT) must be 2 at {target}; a smaller count under a query that raised no \
         error is this build accepting the declaration and silently clamping it"
    );
}

/// Scenario: CAST to TIMESTAMP renders the declared fractional-seconds precision per SQL dialect
#[test]
fn cast_to_timestamp3_emits_milliseconds_and_collapses_the_seeded_pairs() {
    setup();
    let mut conn = exa_conn();
    let expected = ExpectedTimestampPrecision::MILLISECOND;
    let target = expected.declared_column_type;
    let projection_sql = cast_projection_sql(&TSPRECISION_COL_TS.to_uppercase(), target);

    // Exasol treats bare `TIMESTAMP` and `TIMESTAMP(3)` as one type, and the adapter spells
    // precision 3 the first way on every version.
    let pushdown_sql = assert_emits_declares(&mut conn, &projection_sql, "TIMESTAMP");
    let emits = emits_clause(&pushdown_sql);
    assert!(
        !emits.contains("TIMESTAMP("),
        "precision 3 must declare a bare TIMESTAMP, not a parameterized one: {emits}"
    );

    let projected = conn.query_columns(&projection_sql);
    let actual = without_trailing_fraction_zeros(rendered_column(&projected[1], target));
    let want = without_trailing_fraction_zeros(
        TSPRECISION_MICROS
            .iter()
            .map(|&micros| rendered(retained_at(micros, expected.retained_fractional_digits)))
            .collect(),
    );
    assert_eq!(
        actual, want,
        "a {target} emit must retain exactly three fractional digits of every seeded value"
    );
    assert_pushed_to_scan_udf(
        &mut conn,
        &projection_sql,
        "the TIMESTAMP(3) cast projection",
    );

    let distinct_sql = format!(
        "SELECT COUNT(DISTINCT CAST({} AS {target})) FROM {}",
        TSPRECISION_COL_TS.to_uppercase(),
        qualified_probe()
    );
    assert_eq!(
        conn.query_scalar_i64(&distinct_sql),
        expected.distinct_count,
        "COUNT(DISTINCT) must be {} at {target} — the two seeded pairs share a millisecond prefix",
        expected.distinct_count
    );
}

/// Scenario: A CAST to TIMESTAMP without a precision compares at three fractional digits
#[test]
fn cast_to_bare_timestamp_filters_at_milliseconds_like_native() {
    setup();
    let mut conn = exa_conn();
    let table = qualified_probe();

    // The seeded pairs share a millisecond prefix: `.000001` and `.000002` truncate to `.000`,
    // `.123456` and `.123457` to `.123`.
    let filters = [
        "CAST(TS AS TIMESTAMP) = TIMESTAMP '2024-01-01 00:00:00.000'",
        "CAST(TS AS TIMESTAMP) = TIMESTAMP '2024-01-01 00:00:00.123'",
        "CAST(TS AS TIMESTAMP) > TIMESTAMP '2024-01-01 00:00:00.000'",
    ];
    assert_filters_match_native_copy(&mut conn, &table, "TS", &filters);
    /// Each filter matches one seeded pair of rows.
    const SEEDED_PAIR_ROWS: i64 = 2;
    for filter in &filters {
        let count_sql = format!("SELECT COUNT(*) FROM {table} WHERE {filter}");
        assert_eq!(
            conn.query_scalar_i64(&count_sql),
            SEEDED_PAIR_ROWS,
            "{count_sql} must count one seeded pair"
        );
        let pushed = isolated_pushdown_statement(&mut conn, &count_sql);
        assert!(
            pushed.contains(SCAN_SCRIPT_NAME) && pushed.contains("AS TIMESTAMP(3))"),
            "{filter} must stay in the scan's WHERE clause at three fractional digits: {pushed}"
        );
    }
}

/// Scenario: A CAST to TIMESTAMP WITH LOCAL TIME ZONE keeps its declared precision
/// Scenario: Projected CAST expression preserves the declared TIMESTAMP fractional-seconds precision in its EMITS type
#[test]
fn cast_to_timestamp_with_local_time_zone_matches_native() {
    setup();
    let mut conn = exa_conn();
    let target = if engine_honors_declared_precision(&mut conn) {
        "TIMESTAMP(6) WITH LOCAL TIME ZONE"
    } else {
        "TIMESTAMP WITH LOCAL TIME ZONE"
    };
    let query = format!("SELECT ID, CAST(TS AS {target}) FROM {{T}} ORDER BY ID");
    let table = qualified_probe();

    assert_queries_match_native_copy(&mut conn, &table, "TS", &[query.as_str()]);

    let projection_sql = query.replace("{T}", &table);
    assert_pushed_to_scan_udf(&mut conn, &projection_sql, "the TSLTZ cast projection");
    let pushed = isolated_pushdown_statement(&mut conn, &projection_sql);
    let emits = emits_clause(&pushed);
    assert!(
        !emits.contains("LOCAL TIME ZONE"),
        "the scan cannot emit a TIMESTAMP WITH LOCAL TIME ZONE column: {emits}"
    );
    assert!(
        pushed.contains(&format!("AS {target})")),
        "the wrapper must cast to {target}: {pushed}"
    );
}

#[test]
fn declined_cast_to_timestamp2_is_computed_natively_by_exasol_in_the_wrapper() {
    setup();
    let mut conn = exa_conn();
    if !accepts_every_cast_precision(&mut conn) {
        return;
    }
    let declined_target = "TIMESTAMP(2)";
    let projection_sql = cast_projection_sql(&TSPRECISION_COL_TS.to_uppercase(), declined_target);

    let pushdown_sql = isolated_pushdown_statement(&mut conn, &projection_sql);
    assert!(
        pushdown_sql.contains(r#"AS "LHS_T0""#),
        "a declined CAST target must route to the qualified single-table wrapper: {pushdown_sql}"
    );
    assert!(
        pushdown_sql.contains(&format!("AS {declined_target})")),
        "the wrapper's outer select list must carry the declined CAST: {pushdown_sql}"
    );
    let emits = emits_clause(&pushdown_sql);
    assert!(
        !emits.contains(declined_target),
        "the scan must emit the raw {} column, never the declined {declined_target} target: \
         {emits}",
        TSPRECISION_COL_TS.to_uppercase()
    );

    let native_sql = format!(
        "SELECT {}",
        TSPRECISION_MICROS
            .iter()
            .map(|&micros| format!(
                "CAST(TIMESTAMP '{}' AS {declined_target})",
                rendered(micros)
            ))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let native = without_trailing_fraction_zeros(
        conn.query_columns(&native_sql)
            .iter()
            .enumerate()
            .map(|(i, column)| rendered_column(column, &format!("native cast {i}"))[0].clone())
            .collect(),
    );

    let projected = conn.query_columns(&projection_sql);
    let actual = without_trailing_fraction_zeros(rendered_column(&projected[1], declined_target));
    assert_eq!(
        actual, native,
        "the declined CAST must return exactly what Exasol computes natively for the same \
         expression over the same literals — the wrapper is the component evaluating it"
    );
}

#[test]
fn iceberg_nanosecond_source_column_is_declared_and_retained_per_engine_arm() {
    setup();
    let mut conn = exa_conn();
    let table = served_table();
    let ts_ns_column = TSPRECISION_COL_TS_NS.to_uppercase();

    let (expected, expected_distinct) = if engine_honors_declared_precision(&mut conn) {
        (ExpectedTimestampPrecision::NANOSECOND, 2)
    } else {
        (ExpectedTimestampPrecision::MILLISECOND, 1)
    };

    let declared = declared_type(&mut conn, VS_NAME, &table, &ts_ns_column);
    assert_eq!(
        declared, expected.declared_column_type,
        "an Iceberg timestamp_ns column must be declared {} on this engine, got {declared}",
        expected.declared_column_type
    );

    let distinct_sql = format!(
        "SELECT COUNT(DISTINCT {ts_ns_column}) FROM {}",
        qualified_probe()
    );
    assert_eq!(
        conn.query_scalar_i64(&distinct_sql),
        expected_distinct,
        "the two seeded instants differ only below the microsecond, so COUNT(DISTINCT \
         {ts_ns_column}) must be {expected_distinct} at {}",
        expected.declared_column_type
    );
    assert_pushed_to_scan_udf(&mut conn, &distinct_sql, "the nanosecond distinct count");
}

/// The scan's `date_part` call over `unit`, with the doubled quotes of the scan spec literal.
fn scan_date_part(unit: &str) -> String {
    format!("date_part(''{unit}''")
}

type NativeCase<'a> = (String, PathCheck<'a>, Expect);

fn native_copy_mismatches(table: &str, cases: &[NativeCase]) -> Vec<String> {
    case_failures(cases, exa_conn, |conn, (query, path, expect)| {
        native_copy_mismatch(conn, table, NATIVE_COPY, query, *path, *expect)
    })
}

/// Scenario: SECOND and EXTRACT(SECOND) return native results through the virtual schema
/// Scenario: An unprojected SECOND group key takes the type of its argument's precision
/// Scenario: SECOND over a DATE takes each version's type
/// Scenario: SECOND over any other argument, or EXTRACT(SECOND) over a DATE, runs in Exasol
#[test]
fn second_and_extract_second_match_a_native_copy() {
    setup();
    let mut conn = exa_conn();
    let microsecond = scan_date_part("microsecond");
    // On 8.x a nanosecond column is declared bare TIMESTAMP, so the scan reads its microseconds.
    let nanosecond = if engine_honors_declared_precision(&mut conn) {
        scan_date_part("nanosecond")
    } else {
        microsecond.clone()
    };
    // Exasol 8 types SECOND of a DATE as a TIMESTAMP(3)'s seconds, so the scan reads its microseconds.
    let second_of_date = if engine_honors_declared_precision(&mut conn) {
        scan_date_part("second")
    } else {
        microsecond.clone()
    };

    let mut cases: Vec<NativeCase> = Vec::new();
    for (column, marker, filter, grouped) in [
        (
            "TS",
            &microsecond,
            "> 0.1",
            "SELECT {call}, COUNT(*) FROM {T} GROUP BY {call}",
        ),
        (
            "TS_NS",
            &nanosecond,
            "= 0.000000002",
            "SELECT COUNT(*) FROM {T} GROUP BY {call}",
        ),
    ] {
        for call in [
            format!("SECOND({column})"),
            format!("EXTRACT(SECOND FROM {column})"),
        ] {
            cases.extend([
                (
                    format!("SELECT ID, {call} FROM {{T}} ORDER BY ID"),
                    PathCheck::Has(marker),
                    Expect::Rows,
                ),
                (
                    format!("SELECT ID FROM {{T}} WHERE {call} {filter} ORDER BY ID"),
                    PathCheck::Has(marker),
                    Expect::Rows,
                ),
                (
                    grouped.replace("{call}", &call),
                    PathCheck::Split,
                    Expect::Rows,
                ),
            ]);
        }
    }
    cases.extend([
        (
            "SELECT ID, SECOND(TSTZ) FROM {T} ORDER BY ID".to_string(),
            PathCheck::Has(&microsecond),
            Expect::Rows,
        ),
        (
            "SELECT MAX(SECOND(TS)) + 1, SUM(SECOND(TS_NS)) FROM {T}".to_string(),
            PathCheck::Split,
            Expect::Rows,
        ),
        (
            "SELECT ID, SECOND(CAST(TS AS TIMESTAMP)) FROM {T} ORDER BY ID".to_string(),
            PathCheck::Has(&microsecond),
            Expect::Rows,
        ),
        (
            "SELECT ID, SECOND(CAST(TS AS DATE)) FROM {T} ORDER BY ID".to_string(),
            PathCheck::Has(&second_of_date),
            Expect::Rows,
        ),
        (
            "SELECT ID, EXTRACT(SECOND FROM CAST(TS AS DATE)) FROM {T} ORDER BY ID".to_string(),
            PathCheck::Unchecked,
            Expect::Error,
        ),
        (
            "SELECT ID, SECOND(TS, 2) FROM {T} ORDER BY ID".to_string(),
            PathCheck::Lacks("date_part("),
            Expect::Rows,
        ),
        (
            "SELECT ID, SECOND(DATE_TRUNC('second', TS)) FROM {T} ORDER BY ID".to_string(),
            PathCheck::Has(&microsecond),
            Expect::Rows,
        ),
        (
            "SELECT ID FROM {T} WHERE SECOND(ADD_MINUTES(TS, 30)) > 0.1 ORDER BY ID".to_string(),
            PathCheck::Has(&microsecond),
            Expect::Rows,
        ),
        (
            "SELECT COUNT(*) FROM {T} GROUP BY SECOND(COALESCE(TS_NS, TS))".to_string(),
            // A COALESCE that mixes nanoseconds with microseconds runs in Exasol, except on
            // Exasol 8, which declares both columns with 3 digits.
            if engine_honors_declared_precision(&mut conn) {
                PathCheck::Wrapper
            } else {
                PathCheck::Split
            },
            Expect::Rows,
        ),
    ]);
    if engine_honors_declared_precision(&mut conn) {
        // DataFusion parses only TIMESTAMP(0|3|6|9), so a CAST to any other precision runs in Exasol.
        cases.push((
            "SELECT ID, SECOND(CAST(TS AS TIMESTAMP(7))) FROM {T} ORDER BY ID".to_string(),
            PathCheck::Lacks("date_part("),
            Expect::Rows,
        ));
    }
    let probe = qualified_probe();
    create_native_copy(&mut conn, &probe, "TS, TSTZ, TS_NS");
    let mut failures = native_copy_mismatches(&probe, &cases);

    // Every probe value sits at second 0, so these rows compare the whole-second part.
    lakehouse_vs();
    let all_types = vs_table(LAKEHOUSE_VS, E2E_ALL_TYPES_TABLE);
    create_native_copy(&mut conn, &all_types, "C_TIMESTAMPTZ, C_TIMESTAMP_NS");
    let whole_second_cases: Vec<NativeCase> = [
        (
            "SELECT ID, SECOND(C_TIMESTAMPTZ) FROM {T} ORDER BY ID",
            &microsecond,
        ),
        (
            "SELECT ID, EXTRACT(SECOND FROM C_TIMESTAMP_NS) FROM {T} ORDER BY ID",
            &nanosecond,
        ),
        (
            "SELECT ID FROM {T} WHERE SECOND(C_TIMESTAMPTZ) > 45 ORDER BY ID",
            &microsecond,
        ),
        (
            "SELECT ID FROM {T} WHERE EXTRACT(SECOND FROM C_TIMESTAMP_NS) = 45.123 ORDER BY ID",
            &nanosecond,
        ),
    ]
    .into_iter()
    .map(|(query, marker)| (query.to_string(), PathCheck::Has(marker), Expect::Rows))
    .collect();
    failures.extend(native_copy_mismatches(&all_types, &whole_second_cases));

    assert!(
        failures.is_empty(),
        "{} of {} SECOND cases differ from native Exasol:\n{}",
        failures.len(),
        cases.len() + whole_second_cases.len(),
        failures.join("\n")
    );
}

/// The scan's integer count of one time-difference argument, which no other scan form renders.
const TIME_DIFFERENCE_COUNT: &str = "AS BIGINT) AS DECIMAL(19,0))";

/// Scenario: HOURS_BETWEEN and MINUTES_BETWEEN divide the exact difference by the scale, then by the unit
/// Scenario: SECONDS_BETWEEN returns an exact decimal at the larger declared precision
/// Scenario: A time difference counts each argument in its own unit
/// Scenario: A time difference takes its scale from the declared precisions
/// Scenario: A time difference over an argument of unknown precision runs in Exasol
#[test]
fn time_between_matches_a_native_copy() {
    setup();
    let mut conn = exa_conn();
    let nanosecond = engine_honors_declared_precision(&mut conn);
    let end_of_validity = "TIMESTAMP '9999-12-31 00:00:00.5'";
    // Typed TIMESTAMP(9), but its value holds 1 digit, which a nanosecond count cannot reach.
    let padded_end_of_validity = "TIMESTAMP '9999-12-31 00:00:00.500000000'";

    // A span of 24 years tells a count in the finer unit from a count in nanoseconds.
    let mut calls: Vec<String> = ["HOURS", "MINUTES"]
        .map(|unit| format!("{unit}_BETWEEN(TS, TIMESTAMP '2000-01-01 00:00:00.5')"))
        .into();
    for (first, second) in [
        ("TS_NS", "TS"),
        ("TS", "TIMESTAMP '2023-12-31 22:59:59.123'"),
        // Exasol 8 parses no TIMESTAMP precision, and both versions read the bare one as 3 digits.
        ("CAST(TS AS TIMESTAMP)", "TIMESTAMP '2023-12-31 22:59:59.5'"),
        ("TS", "TSTZ"),
        ("CAST(TS AS DATE)", "TS"),
    ] {
        for unit in ["HOURS", "MINUTES", "SECONDS"] {
            calls.push(format!("{unit}_BETWEEN({first}, {second})"));
        }
    }
    // Exasol 2025 types it TIMESTAMP(9) though its values hold 0 digits, so the scale is 9. Its
    // text depends on ID, so Exasol cannot fold it into a literal.
    let without_fraction =
        "TO_TIMESTAMP('2000-01-' || LPAD(ID, 2, '0') || ' 00:00:00', 'YYYY-MM-DD HH24:MI:SS')";
    let mut pairs = vec![
        (end_of_validity, "TS"),
        (end_of_validity, "TS_NS"),
        (padded_end_of_validity, "TS"),
        (padded_end_of_validity, "TS_NS"),
        ("TS", without_fraction),
    ];
    // Exasol 8 types every TIMESTAMP with 3 digits, so only a later version holds s = 1 or 7.
    // Before 1970, Exasol 8 narrows `TS` to milliseconds, where Arrow truncates and Exasol floors.
    if nanosecond {
        pairs.extend([
            ("ADD_DAYS(TS, -19725)", "TIMESTAMP '1969-12-30 00:00:00'"),
            (
                "CAST(TS AS TIMESTAMP(0))",
                "TIMESTAMP '2000-01-01 00:00:00.5'",
            ),
            ("TS", "TIMESTAMP '2023-12-31 23:59:59.1234567'"),
        ]);
    }
    for (first, second) in pairs {
        for unit in ["HOURS", "SECONDS"] {
            calls.push(format!("{unit}_BETWEEN({first}, {second})"));
        }
    }
    if nanosecond {
        // More than 292 years apart, so their nanosecond counts differ by more than an Int64.
        calls.push("SECONDS_BETWEEN(TS_NS, TIMESTAMP '1700-01-01 00:00:00.000000001')".into());
        calls.push("HOURS_BETWEEN(TS_NS, TIMESTAMP '2023-12-31 23:59:59.999999999')".into());
    }
    let mut queries: Vec<String> = calls
        .iter()
        .map(|call| format!("SELECT ID, {call} FROM {{T}} ORDER BY ID"))
        .collect();
    // A difference some rows hold. Exasol 8 holds both columns at millisecond precision.
    let held = if nanosecond { "-0.000000999" } else { "-0.123" };
    queries.extend([
        format!("SELECT ID FROM {{T}} WHERE SECONDS_BETWEEN(TS_NS, TS) = {held} ORDER BY ID"),
        "SELECT ID FROM {T} WHERE HOURS_BETWEEN(TS_NS, TIMESTAMP '2023-12-31 23:00:00') > 1 ORDER BY ID"
            .to_string(),
    ]);
    let mut cases: Vec<NativeCase> = queries
        .into_iter()
        .map(|query| (query, PathCheck::Has(TIME_DIFFERENCE_COUNT), Expect::Rows))
        .collect();
    // A literal of more than 6 digits outside the nanosecond range has no nanosecond count.
    if nanosecond {
        cases.push((
            "SELECT ID, SECONDS_BETWEEN(TS, TIMESTAMP '9999-12-31 00:00:00.500000001') FROM {T} ORDER BY ID"
                .to_string(),
            PathCheck::Lacks(TIME_DIFFERENCE_COUNT),
            Expect::Rows,
        ));
    }
    // A TIMESTAMP WITH LOCAL TIME ZONE has no known precision, so Exasol computes the difference.
    cases.push((
        "SELECT ID, SECONDS_BETWEEN(CAST(TS AS TIMESTAMP WITH LOCAL TIME ZONE), TS_NS) FROM {T} ORDER BY ID"
            .to_string(),
        PathCheck::Lacks(TIME_DIFFERENCE_COUNT),
        Expect::Rows,
    ));
    let probe = qualified_probe();
    create_native_copy(&mut conn, &probe, "TS, TSTZ, TS_NS");
    let failures = native_copy_mismatches(&probe, &cases);

    assert!(
        failures.is_empty(),
        "{} of {} time-difference cases differ from native Exasol:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/// Scenario: A TIMESTAMP computes at the unit of the digits its values hold
#[test]
fn a_timestamp_literal_with_trailing_zeros_computes_at_its_significant_digits() {
    setup();
    let mut conn = exa_conn();
    // Exasol 8 types every TIMESTAMP literal as TIMESTAMP(3), so only a later version sends 9 digits.
    if !engine_honors_declared_precision(&mut conn) {
        return;
    }
    // Typed TIMESTAMP(9), but its value holds 0 digits, so it computes in microseconds, which
    // reach 9999 where nanoseconds stop at 2262.
    let literal = "TIMESTAMP '9999-12-30 00:00:00.000000000'";
    // The scan SQL travels inside an Exasol string literal, which doubles each quote.
    let in_microseconds =
        "arrow_cast(''9999-12-30 00:00:00.000000000'', ''Timestamp(Microsecond, None)'')";
    let cases: Vec<NativeCase> = [
        format!("SELECT ID, CASE WHEN ID > 0 THEN {literal} ELSE TS END FROM {{T}} ORDER BY ID"),
        format!("SELECT ID, GREATEST({literal}, TS) FROM {{T}} ORDER BY ID"),
        format!("SELECT ID, ADD_DAYS({literal}, -ID) FROM {{T}} ORDER BY ID"),
    ]
    .into_iter()
    .map(|query| (query, PathCheck::Has(in_microseconds), Expect::Rows))
    .collect();
    let probe = qualified_probe();
    create_native_copy(&mut conn, &probe, "TS, TSTZ, TS_NS");
    let failures = native_copy_mismatches(&probe, &cases);

    assert!(
        failures.is_empty(),
        "{} of {} cases over a literal with trailing zeros differ from native Exasol:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/// Scenario: Every pruning path keeps every file with a matching row for every column type
#[test]
fn iceberg_timestamp_literal_prunes_at_its_columns_unit() {
    setup();
    let mut conn = exa_conn();
    // Exasol 8 rounds a TIMESTAMP literal to milliseconds before the pushdown, so no literal
    // finer than a column's unit reaches the adapter there.
    if !engine_honors_declared_precision(&mut conn) {
        return;
    }
    let ts_ns_column = TSPRECISION_COL_TS_NS.to_uppercase();
    let ts_column = TSPRECISION_COL_TS.to_uppercase();
    for (column, literal, count, scanned) in [
        (&ts_ns_column, "000000002", 0, false),
        (&ts_ns_column, "000000001", 2, true),
        (&ts_column, "123457", 0, false),
        (&ts_column, "1234575", 0, true),
    ] {
        let sql = format!(
            "SELECT COUNT(*) FROM {} WHERE {column} > TIMESTAMP '2024-01-01 00:00:00.{literal}'",
            qualified_probe()
        );
        assert_eq!(conn.query_scalar_i64(&sql), count, "{sql}");
        let plan = isolated_pushdown_statement(&mut conn, &sql);
        assert_eq!(
            plan.contains(SCAN_SCRIPT_NAME),
            scanned,
            "a literal must prune the file exactly when its column's unit holds it and no \
                 row matches: {plan}"
        );
    }
}

/// Scenario: A result with more than 6 fractional digits runs in Exasol
/// Scenario: A comparison over a result with more than 6 fractional digits runs in the scan
#[test]
fn date_addition_over_a_nanosecond_timestamp_runs_in_exasol_like_native() {
    setup();
    let mut conn = exa_conn();
    if !engine_honors_declared_precision(&mut conn) {
        return;
    }
    let qualified = qualified_probe();
    create_native_copy(&mut conn, &qualified, "TS, TSTZ, TS_NS");

    // The seeded instants differ only in their last nanosecond digit, so only a result that keeps
    // it equals the literal for a strict subset of the rows.
    let first = chrono::DateTime::from_timestamp_nanos(TSPRECISION_NANOS[0]).naive_utc();
    let functions = [
        ("ADD_DAYS", chrono::Duration::days(1)),
        ("ADD_WEEKS", chrono::Duration::weeks(1)),
        ("ADD_HOURS", chrono::Duration::hours(1)),
        ("ADD_MINUTES", chrono::Duration::minutes(1)),
    ];
    // A select item holds the value, which past 2262-04-11 no nanosecond timestamp holds.
    let values = functions
        .iter()
        .map(|(function, _)| format!("SELECT ID, {function}(TS_NS, ID) FROM {{T}}"))
        .chain(
            [
                "TS_NS + ID",
                "1 + TS_NS",
                "TS_NS - 1",
                "TS_NS - -1",
                "ADD_DAYS(TS_NS, 100000)",
                "TS_NS + 100000",
            ]
            .map(|expression| format!("SELECT ID, {expression} FROM {{T}}")),
        )
        .map(|query| (query, PathCheck::Lacks("vs_add_")));
    // A comparison takes the exact nanosecond count, which spans Exasol's whole range.
    let filters = functions
        .iter()
        .map(|(function, one)| {
            let result = (first + *one).format("%Y-%m-%d %H:%M:%S%.9f");
            format!("SELECT ID FROM {{T}} WHERE {function}(TS_NS, 1) = TIMESTAMP '{result}'")
        })
        .chain([format!(
            "SELECT ID FROM {{T}} WHERE TS_NS + 1 = TIMESTAMP '{}'",
            (first + chrono::Duration::days(1)).format("%Y-%m-%d %H:%M:%S%.9f")
        )])
        .chain(
            [
                "SELECT ID FROM {T} WHERE ADD_DAYS(TS_NS, 1) < TIMESTAMP '9999-12-31 00:00:00'",
                "SELECT ID FROM {T} WHERE ADD_DAYS(TS_NS, 100000) > TS",
                "SELECT ID FROM {T} WHERE TS_NS - 1 BETWEEN TS AND TIMESTAMP '9999-12-31 00:00:00'",
                "SELECT ID FROM {T} WHERE ADD_HOURS(TS_NS, ID) IN (TS_NS, TS)",
                "SELECT ID FROM {T} WHERE NOT (ADD_WEEKS(TS_NS, 20000) <= TS_NS)",
            ]
            .map(String::from),
        )
        .map(|query| (query, PathCheck::Has("_ns_count")));
    let queries: Vec<(String, PathCheck)> = values
        .chain(filters)
        .chain(
            [
                "SELECT COUNT(*) FROM {T} GROUP BY TS_NS + 1",
                "SELECT TS_NS + 1, COUNT(*) FROM {T} GROUP BY TS_NS + 1",
            ]
            .map(|query| (query.to_string(), PathCheck::Wrapper)),
        )
        .collect();
    let failures = case_failures(&queries, exa_conn, |conn, (query, path)| {
        native_copy_mismatch(conn, &qualified, NATIVE_COPY, query, *path, Expect::Rows)
    });

    assert!(
        failures.is_empty(),
        "a date addition over a TIMESTAMP(9) column must match native:\n{}",
        failures.join("\n")
    );
}

/// Scenario: A timestamp filter compares at full precision
#[test]
fn a_derived_timestamp_operand_compares_with_a_finer_literal_like_native() {
    setup();
    let mut conn = exa_conn();
    let table = qualified_probe();

    // Every literal spells more digits than its operand's precision, so each case is floored
    // except the DATE, which compares at the literal's unit.
    let filters = [
        "COALESCE(TS, TIMESTAMP '2000-01-01 00:00:00') < TIMESTAMP '2024-01-01 00:00:00.1234565'",
        "GREATEST(TS, TIMESTAMP '2000-01-01 00:00:00.1') = TIMESTAMP '2024-01-01 00:00:00.1234561'",
        "LEAST(TS, TIMESTAMP '2099-01-01 00:00:00') BETWEEN TIMESTAMP '2024-01-01 00:00:00.0000015' AND TIMESTAMP '2024-01-01 00:00:00.1234565'",
        "CASE WHEN ID > 0 THEN TS END >= TIMESTAMP '2024-01-01 00:00:00.0000015'",
        "NULLIF(TS, TIMESTAMP '2024-01-01 00:00:00.000001') > TIMESTAMP '2024-01-01 00:00:00.0000015'",
        "DATE_TRUNC('second', TS) <> TIMESTAMP '2024-01-01 00:00:00.0000005'",
        "CAST(TS AS DATE) < TIMESTAMP '2024-01-01 00:00:00.5'",
    ];
    assert_filters_match_native_copy(&mut conn, &table, "TS", &filters);
    for filter in filters {
        let pushed = isolated_pushdown_statement(
            &mut conn,
            &format!("SELECT ID FROM {table} WHERE {filter}"),
        );
        assert!(
            pushed.contains(SCAN_SCRIPT_NAME) && pushed.contains("\"filter\":\""),
            "{filter} must stay in the scan's WHERE clause: {pushed}"
        );
    }
}

/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
/// Scenario: DATE_TRUNC runs in Exasol for a unit or source the scan cannot match
/// Scenario: TRUNC and ROUND run in the scan only over numbers
#[test]
fn date_truncation_matches_a_native_copy() {
    setup();
    let mut conn = exa_conn();
    let qualified = qualified_probe();
    create_native_copy(&mut conn, &qualified, "TS");

    // Each source is unfolded: a CASE over ID, or ADD_DAYS moving the column to about 9964.
    let sources = [
        "CASE WHEN ID > 0 THEN DATE '0001-01-01' END",
        "CASE WHEN ID > 0 THEN DATE '9999-12-31' END",
        "CASE WHEN ID > 0 THEN TIMESTAMP '0001-01-01 12:34:56.123456' END",
        "CASE WHEN ID > 0 THEN TIMESTAMP '9999-12-31 23:59:59.999999' END",
        "ADD_DAYS(TS, 2900000)",
        // A TIMESTAMP(9) whose values hold no fraction.
        "TO_TIMESTAMP(CASE WHEN ID > 0 THEN '9999-12-31' END, 'YYYY-MM-DD')",
    ];
    let mut cases: Vec<NativeCase> = Vec::new();
    for source in sources {
        for unit in ["day", "month", "quarter", "year"] {
            let call = format!("DATE_TRUNC('{unit}', {source})");
            let in_scan = match (unit, source.contains("DATE '")) {
                ("day", false) => PathCheck::Has("date_trunc"),
                ("day", true) => PathCheck::Lacks("date_trunc"),
                _ => PathCheck::Has("vs_date_trunc"),
            };
            cases.extend([
                (
                    format!("SELECT ID, {call} FROM {{T}}"),
                    in_scan,
                    Expect::Rows,
                ),
                (
                    format!("SELECT ID FROM {{T}} WHERE {call} <> DATE '2000-01-01'"),
                    PathCheck::Unchecked,
                    Expect::Rows,
                ),
                (
                    format!("SELECT {call}, COUNT(*) FROM {{T}} GROUP BY {call}"),
                    PathCheck::Unchecked,
                    Expect::Rows,
                ),
                (
                    format!("SELECT MAX({call}) FROM {{T}}"),
                    PathCheck::Unchecked,
                    Expect::Rows,
                ),
            ]);
        }
    }
    // Each runs in Exasol, so the scan returns raw rows for a query grouped by it.
    for (call, marker) in [
        ("TRUNC(TS)", "trunc("),
        ("ROUND(TS)", "round("),
        ("TRUNC(CAST(TS AS DATE))", "trunc("),
        ("ROUND(CAST(TS AS DATE))", "round("),
        ("TRUNC(CAST(TS AS DATE), 'MM')", "trunc("),
        ("DATE_TRUNC('decade', TS)", "date_trunc"),
        ("DATE_TRUNC('century', TS)", "date_trunc"),
        ("DATE_TRUNC('millennium', TS)", "date_trunc"),
        (
            "DATE_TRUNC(CASE WHEN ID > 0 THEN 'month' END, TS)",
            "date_trunc",
        ),
    ] {
        let lacks = PathCheck::Lacks(marker);
        cases.extend([
            (format!("SELECT ID, {call} FROM {{T}}"), lacks, Expect::Rows),
            (
                format!("SELECT ID FROM {{T}} WHERE {call} <> DATE '2000-01-01'"),
                lacks,
                Expect::Rows,
            ),
            (
                format!("SELECT {call}, COUNT(*) FROM {{T}} GROUP BY {call}"),
                PathCheck::Wrapper,
                Expect::Rows,
            ),
            (
                format!("SELECT MIN({call}) FROM {{T}}"),
                lacks,
                Expect::Rows,
            ),
        ]);
    }
    // A calendar truncation writes its source once, so a nested one stays in the scan.
    for nested in [
        "DATE_TRUNC('quarter', DATE_TRUNC('quarter', DATE_TRUNC('month', TS)))",
        "DATE_TRUNC('year', DATE_TRUNC('month', CAST(TS AS DATE)))",
    ] {
        cases.push((
            format!("SELECT ID, {nested} FROM {{T}}"),
            PathCheck::Has("vs_date_trunc"),
            Expect::Rows,
        ));
    }
    cases.extend([
        (
            "SELECT ID FROM {T} WHERE DATE_TRUNC('year', DATE_TRUNC('month', CAST(TS AS DATE))) \
             <> DATE '2000-01-01'"
                .into(),
            PathCheck::Has("vs_date_trunc"),
            Expect::Rows,
        ),
        (
            "SELECT COUNT(*) FROM {T} GROUP BY DATE_TRUNC('year', DATE_TRUNC('month', TS))".into(),
            PathCheck::Split,
            Expect::Rows,
        ),
    ]);
    let mut failures = native_copy_mismatches(&qualified, &cases);

    let week = "DATE_TRUNC('week', TS)";
    let week_cases: Vec<NativeCase> = vec![
        (
            format!("SELECT ID, {week} FROM {{T}}"),
            PathCheck::Lacks("date_trunc"),
            Expect::Rows,
        ),
        (
            format!("SELECT ID FROM {{T}} WHERE {week} <> DATE '2000-01-01'"),
            PathCheck::Lacks("date_trunc"),
            Expect::Rows,
        ),
        (
            format!("SELECT {week}, COUNT(*) FROM {{T}} GROUP BY {week}"),
            PathCheck::Wrapper,
            Expect::Rows,
        ),
        (
            format!("SELECT MAX({week}) FROM {{T}}"),
            PathCheck::Lacks("date_trunc"),
            Expect::Rows,
        ),
    ];
    for first_day in [1, 7] {
        let session = || {
            let mut conn = exa_conn();
            conn.execute(&format!(
                "ALTER SESSION SET NLS_FIRST_DAY_OF_WEEK = {first_day}"
            ));
            conn
        };
        failures.extend(case_failures(
            &week_cases,
            session,
            |conn, (query, path, expect)| {
                native_copy_mismatch(conn, &qualified, NATIVE_COPY, query, *path, *expect)
                    .map(|failure| format!("NLS_FIRST_DAY_OF_WEEK = {first_day}: {failure}"))
            },
        ));
    }
    assert!(
        failures.is_empty(),
        "date truncation must match native:\n{}",
        failures.join("\n")
    );
}
