//! Stored NaNs read as NULL (#393): each query over the stored-NaN table must return what it
//! returns over a native copy, where Exasol stored every NaN as NULL. A NaN or an infinity that a
//! pushed function computes fails the query, as native Exasol fails it (#246, #394).

use crate::common::e2e_harness::PathCheck::Has;
use crate::common::e2e_harness::*;
use crate::common::pruning_cases::read_footer;
use crate::common::seed::{
    DOUBLE_NAN_FILES, DOUBLE_NAN_NAMESPACE, DOUBLE_NAN_TABLE, DOUBLE_NAN_UNCOUNTED_FILE,
};
use crate::fixtures::{DOUBLE_NAN_VS, double_nan_vs, vs_table};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;

/// The scan reads `VAL` with its NaNs as NULL, as the scan spec embeds it.
const VAL_AS_NULL: &str = r#"CASE WHEN isnan(\"VAL\") THEN NULL ELSE \"VAL\" END"#;
/// The checked call a pushed `LN` renders to.
const CHECKED_FINITE: &str = "vs_checked_finite(ln(";
/// The guard a bare `VAL` filter adds when a NaN could satisfy it.
const VAL_NOT_NAN: &str = r#"(NOT isnan(\"VAL\"))"#;
const K_NOT_NAN: &str = r#"(NOT isnan(\"K\"))"#;

fn table() -> String {
    vs_table(DOUBLE_NAN_VS, DOUBLE_NAN_TABLE)
}

/// Each `(query, marker)` names its table `{T}`, must return the native copy's rows, and must
/// push a statement that holds `marker`.
#[track_caller]
fn assert_match_native(cases: &[(&str, &str)]) {
    double_nan_vs();
    let mut conn = exa_conn();
    create_native_copy(&mut conn, &table(), "VAL, K");
    let table = table();
    let failures = case_failures(cases, exa_conn, |conn, (query, marker)| {
        native_copy_mismatch(conn, &table, NATIVE_COPY, query, Has(marker), Expect::Rows)
    });
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/// The seeded data files in [`DOUBLE_NAN_FILES`] order, then [`DOUBLE_NAN_UNCOUNTED_FILE`], each
/// with its footer.
fn seeded_files() -> Vec<(String, ParquetMetaData)> {
    let fixture = runtime().block_on(resolve_fixture_files(
        DOUBLE_NAN_NAMESPACE,
        DOUBLE_NAN_TABLE,
    ));
    let mut files: Vec<(String, ParquetMetaData)> = fixture
        .into_iter()
        .map(|file| {
            let footer = read_footer(&file.path);
            (file.path, footer)
        })
        .collect();
    files.sort_by(|left, right| {
        row_group_range(&left.1, "id")
            .0
            .total_cmp(&row_group_range(&right.1, "id").0)
    });
    files
}

/// The min and max that the only row group of `footer` records for `column`.
#[track_caller]
fn row_group_range(footer: &ParquetMetaData, column: &str) -> (f64, f64) {
    assert_eq!(
        footer.num_row_groups(),
        1,
        "each seeded file holds one row group"
    );
    let chunk = footer
        .row_group(0)
        .columns()
        .iter()
        .find(|chunk| chunk.column_path().string() == column)
        .unwrap_or_else(|| panic!("the footer holds column {column}"));
    match chunk.statistics() {
        Some(Statistics::Double(range)) => (
            *range.min_opt().expect("a min"),
            *range.max_opt().expect("a max"),
        ),
        Some(Statistics::Int64(range)) => (
            *range.min_opt().expect("a min") as f64,
            *range.max_opt().expect("a max") as f64,
        ),
        other => panic!("{column} records no numeric min and max: {other:?}"),
    }
}

/// The row groups of the first and third data files hold a NaN outside their statistics, which
/// span every number they hold, so a filter that holds over that range skips the row check.
/// Scenario: A filter over a bare DOUBLE column reads a stored NaN as NULL
#[test]
fn bare_double_filter_reads_stored_nan_as_null() {
    double_nan_vs();
    let files = seeded_files();
    assert_eq!(row_group_range(&files[0].1, "k"), (2.0, 2.0));
    assert_eq!(row_group_range(&files[2].1, "val"), (-5.0, 120.0));
    assert_match_native(&[
        ("SELECT ID FROM {T} WHERE VAL > 100", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL >= 120", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL <> 0", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL = K", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL < 50", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL = 0", VAL_NOT_NAN),
        (
            "SELECT ID FROM {T} WHERE VAL BETWEEN 0 AND 200",
            VAL_NOT_NAN,
        ),
        ("SELECT ID FROM {T} WHERE VAL IN (0, 1)", VAL_NOT_NAN),
        (
            "SELECT ID FROM {T} WHERE VAL BETWEEN -10 AND 300",
            VAL_NOT_NAN,
        ),
        ("SELECT ID FROM {T} WHERE VAL < 200", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE K = 2", K_NOT_NAN),
        ("SELECT ID FROM {T} WHERE K IN (2, 3)", K_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL IS NULL", r#"isnan(\"VAL\")"#),
        ("SELECT ID FROM {T} WHERE VAL IS NOT NULL", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE NOT (VAL <= 100)", VAL_AS_NULL),
        ("SELECT ID, VAL FROM {T} WHERE VAL > 100", VAL_NOT_NAN),
    ]);
}

/// Scenario: A stored NaN reads as NULL in every computed expression and aggregate
#[test]
fn stored_nan_reads_as_null_in_expressions_and_aggregates() {
    assert_match_native(&[
        ("SELECT ID, VAL + 1 FROM {T}", VAL_AS_NULL),
        ("SELECT ID, NVL(VAL, -1) FROM {T}", VAL_AS_NULL),
        (
            "SELECT COUNT(*), COUNT(VAL), SUM(VAL), AVG(VAL), MIN(VAL), MAX(VAL) FROM {T}",
            VAL_AS_NULL,
        ),
        (
            "SELECT K, MIN(VAL), COUNT(VAL) FROM {T} GROUP BY K",
            VAL_AS_NULL,
        ),
        ("SELECT VAL, COUNT(*) FROM {T} GROUP BY VAL", PARTIAL),
        ("SELECT COUNT(DISTINCT VAL) FROM {T}", "LAKEHOUSE_SCAN"),
        (
            "SELECT ID, VAL FROM {T} ORDER BY VAL DESC NULLS LAST LIMIT 2",
            "LAKEHOUSE_SCAN",
        ),
        (
            "SELECT VAL FROM {T} ORDER BY VAL ASC NULLS FIRST LIMIT 5",
            "LAKEHOUSE_SCAN",
        ),
        // The workaround docs/semantic-differences.md gives for a guard under OR.
        (
            "SELECT ID FROM {T} WHERE VAL <= 100 OR CASE WHEN VAL > 100 THEN LN(VAL - 100) END > 1",
            CHECKED_FINITE,
        ),
        // A bare column is emitted as stored, and arrives in Exasol as NULL.
        ("SELECT ID, VAL FROM {T}", r#""projection":["ID","VAL"]"#),
    ]);
}

/// The first data file holds NaNs and no NULL, so a null count alone would prune it.
/// Scenario: A null test keeps the files that hold NaNs
#[test]
fn null_test_keeps_file_of_nans() {
    double_nan_vs();
    let mut conn = exa_conn();
    let expected = DOUBLE_NAN_FILES
        .iter()
        .chain([&DOUBLE_NAN_UNCOUNTED_FILE])
        .flat_map(|file| file.iter())
        .filter(|row| row.1.is_none_or(f64::is_nan))
        .count() as i64;
    for filter in ["VAL IS NULL", "NOT (VAL IS NOT NULL)"] {
        let query = format!("SELECT COUNT(*) FROM {} WHERE {filter}", table());
        assert_eq!(
            conn.query_scalar_i64(&query),
            expected,
            "{filter} counts the NULL rows and the NaN rows of every file"
        );
    }
}

/// The data files hold, in `K`: NaN and 2; numbers only; NULL and numbers; a number. In `VAL`: only
/// NaN; NULL and numbers; NaN and numbers; only NaN. The fourth records no NaN count, so no null
/// test can skip it.
/// Scenario: A null test on a float or double column also tests for NaN
#[test]
fn null_test_prunes_iceberg_files_by_nan_count() {
    double_nan_vs();
    let mut conn = exa_conn();
    create_native_copy(&mut conn, &table(), "VAL, K");
    let names: Vec<String> = seeded_files()
        .into_iter()
        .map(|(path, _)| path.rsplit('/').next().unwrap_or_default().to_string())
        .collect();
    let cases = [
        ("K IS NULL", [true, false, true, true]),
        ("VAL IS NULL", [true, true, true, true]),
        ("VAL IS NOT NULL", [false, true, true, true]),
    ];
    for (filter, expected) in cases {
        let query = format!("SELECT COUNT(*) FROM {{T}} WHERE {filter}");
        let plan = isolated_pushdown_statement(&mut conn, &query.replace("{T}", &table()));
        let planned: Vec<bool> = names
            .iter()
            .map(|name| plan.contains(name.as_str()))
            .collect();
        assert_eq!(planned, expected, "{filter}: planned per data file: {plan}");
        let mismatch = native_copy_mismatch(
            &mut conn,
            &table(),
            NATIVE_COPY,
            &query,
            PathCheck::Unchecked,
            Expect::Rows,
        );
        assert!(mismatch.is_none(), "{}", mismatch.unwrap_or_default());
    }
}

/// Native Exasol fails each query; its message names the class, the scan's names the function.
/// Scenario: A pushed function whose result is not finite fails the query
#[test]
fn non_finite_function_result_fails_the_query() {
    double_nan_vs();
    let mut conn = exa_conn();
    create_native_copy(&mut conn, &table(), "VAL, K");
    let table = table();
    let cases = [
        ("SELECT COUNT(*) FROM {T} WHERE LN(VAL - 100) > 1", "LN"),
        ("SELECT ID, LN(VAL - 100) FROM {T}", "LN"),
        ("SELECT COUNT(*) FROM {T} WHERE LOG(10, VAL) < 1", "LOG"),
        ("SELECT ID, ACOS(VAL) FROM {T}", "ACOS"),
        ("SELECT COUNT(*) FROM {T} WHERE ASIN(VAL) >= 0", "ASIN"),
        (
            "SELECT COUNT(*) FROM {T} WHERE POWER(VAL * 1e200, 2) > 0",
            "POWER",
        ),
        ("SELECT COUNT(*) FROM {T} WHERE MOD(VAL, K - K) >= 0", "MOD"),
        ("SELECT COUNT(*) FROM {T} WHERE COT(VAL - VAL) > 0", "COT"),
        ("SELECT COUNT(*) FROM {T} WHERE VAL * 1e307 > 0", "MULT"),
        ("SELECT SUM(LN(VAL - 100)) FROM {T}", "LN"),
    ];
    for (query, function) in cases {
        query_error(&mut conn, &query.replace("{T}", NATIVE_COPY));
        let error = query_error(&mut conn, &query.replace("{T}", &table));
        assert!(
            error.contains("numeric value out of range") && error.contains(function),
            "`{query}` must fail naming the range and {function}: {error}"
        );
    }
    // An overflow to infinity fails only where the infinity reaches a result, as natively.
    let overflows = [
        (
            "SELECT COUNT(*) FROM {T} WHERE EXP(VAL * 10) > 0",
            "exp(",
            Expect::Rows,
        ),
        (
            "SELECT COUNT(*) FROM {T} WHERE SINH(VAL * 10) > 0",
            "sinh(",
            Expect::Rows,
        ),
        (
            "SELECT COUNT(*) FROM {T} WHERE DEGREES(VAL * 1e305) > 0",
            "degrees(",
            Expect::Rows,
        ),
        // Each product stays finite at VAL = 250, so only the sum or the difference overflows.
        (
            "SELECT COUNT(*) FROM {T} WHERE VAL * 7e305 + VAL * 7e305 > 0",
            "LAKEHOUSE_SCAN",
            Expect::Rows,
        ),
        (
            "SELECT COUNT(*) FROM {T} WHERE -(VAL * 7e305) - VAL * 7e305 < 0",
            "LAKEHOUSE_SCAN",
            Expect::Rows,
        ),
        ("SELECT ID, EXP(VAL * 10) FROM {T}", "exp(", Expect::Error),
        (
            "SELECT ID, VAL * 7e305 + VAL * 7e305 FROM {T}",
            "LAKEHOUSE_SCAN",
            Expect::Error,
        ),
        (
            "SELECT SUM(COSH(VAL * 10)) FROM {T}",
            "cosh(",
            Expect::Error,
        ),
        (
            "SELECT SUM(DEGREES(VAL * 1e305)) FROM {T}",
            "degrees(",
            Expect::Error,
        ),
    ];
    for (query, marker, expect) in overflows {
        let mismatch =
            native_copy_mismatch(&mut conn, &table, NATIVE_COPY, query, Has(marker), expect);
        assert!(mismatch.is_none(), "{}", mismatch.unwrap_or_default());
    }
}
