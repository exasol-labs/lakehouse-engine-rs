//! Stored NaNs read as NULL (#393): each query over the stored-NaN table must return what it
//! returns over a native copy, where Exasol stored every NaN as NULL. A NaN or an infinity that a
//! pushed function computes fails the query, as native Exasol fails it (#246, #394).

use crate::common::e2e_harness::PathCheck::Has;
use crate::common::e2e_harness::*;
use crate::common::seed::{DOUBLE_NAN_FILES, DOUBLE_NAN_TABLE};
use crate::fixtures::{DOUBLE_NAN_VS, double_nan_vs, vs_table};

/// The scan reads `VAL` with its NaNs as NULL, as the scan spec embeds it.
const VAL_AS_NULL: &str = r#"CASE WHEN isnan(\"VAL\") THEN NULL ELSE \"VAL\" END"#;
/// The checked call a pushed `LN` renders to.
const CHECKED_FINITE: &str = "vs_checked_finite(ln(";
/// The guard a bare `VAL` filter adds when a NaN could satisfy it.
const VAL_NOT_NAN: &str = r#"(NOT isnan(\"VAL\"))"#;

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

/// Scenario: A filter over a bare DOUBLE column reads a stored NaN as NULL
#[test]
fn bare_double_filter_reads_stored_nan_as_null() {
    assert_match_native(&[
        ("SELECT ID FROM {T} WHERE VAL > 100", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL >= 120", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL <> 0", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL = K", VAL_NOT_NAN),
        ("SELECT ID FROM {T} WHERE VAL < 50", SCAN_FILTER),
        ("SELECT ID FROM {T} WHERE VAL = 0", SCAN_FILTER),
        (
            "SELECT ID FROM {T} WHERE VAL BETWEEN 0 AND 200",
            SCAN_FILTER,
        ),
        ("SELECT ID FROM {T} WHERE VAL IN (0, 1)", SCAN_FILTER),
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
