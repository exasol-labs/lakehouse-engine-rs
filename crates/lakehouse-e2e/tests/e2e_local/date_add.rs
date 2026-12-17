//! `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, `ADD_MINUTES`, `+`, and `-` over the typed table: each query over
//! the virtual table must match the same query over a native copy, and the scan must compute the
//! forms it advertises.

use crate::common::e2e_harness::PathCheck::{Has, Lacks, Split, Unchecked, Wrapper};
use crate::common::e2e_harness::*;
use crate::common::exasol_ws::ExaConn;
use crate::fixtures::{TYPED_COLUMNS, lakehouse_vs, typed_table};
use chrono::{Duration, NaiveDate};

const FUNCTIONS: [&str; 4] = ["ADD_DAYS", "ADD_WEEKS", "ADD_HOURS", "ADD_MINUTES"];

/// A leap day, a month end, and a year end sit among the arguments.
const ARGUMENTS: [&str; 8] = [
    "C_DATE",
    "C_TS",
    "DATE '2024-02-29'",
    "DATE '2023-12-31'",
    "TIMESTAMP '2024-01-31 23:59:59.999999'",
    "TIMESTAMP '2024-12-31 23:30:00.5'",
    "CAST(C_TS AS DATE)",
    "ADD_DAYS(C_DATE, 1)",
];

const COUNTS: [&str; 6] = [
    "ID",
    "C_DOUBLE",
    "-C_DOUBLE",
    "C_DECIMAL_A",
    "C_BOOL",
    "NULL",
];

/// The counts a filter, a grouping, and an aggregate repeat: an integer, a DOUBLE, and NULL.
const REPEATED_COUNTS: [&str; 3] = ["ID", "C_DOUBLE", "NULL"];

const SCAN_FUNCTION: &str = "vs_add_";

struct DateAddCase {
    query: String,
    path: PathCheck<'static>,
}

impl DateAddCase {
    fn new(query: impl Into<String>, path: PathCheck<'static>) -> Self {
        Self {
            query: query.into(),
            path,
        }
    }
}

/// A call over a literal argument and a NULL count never reaches the scan, because Exasol folds
/// it to NULL.
fn scan_path(argument: &str, count: &str) -> PathCheck<'static> {
    if count == "NULL" && (argument.starts_with("DATE") || argument.starts_with("TIMESTAMP")) {
        Unchecked
    } else {
        Has(SCAN_FUNCTION)
    }
}

fn calls<'a>(counts: &'a [&'a str]) -> impl Iterator<Item = (String, PathCheck<'static>)> + 'a {
    FUNCTIONS.into_iter().flat_map(move |function| {
        ARGUMENTS.into_iter().flat_map(move |argument| {
            counts.iter().map(move |count| {
                (
                    format!("{function}({argument}, {count})"),
                    scan_path(argument, count),
                )
            })
        })
    })
}

fn row_cases() -> Vec<DateAddCase> {
    let mut cases = Vec::new();
    for (call, path) in calls(&COUNTS) {
        cases.push(DateAddCase::new(
            format!("SELECT ID, {call} FROM {{T}}"),
            path,
        ));
    }
    for (call, path) in calls(&REPEATED_COUNTS) {
        cases.push(DateAddCase::new(
            format!("SELECT ID FROM {{T}} WHERE {call} > TIMESTAMP '2024-01-03 12:00:00'"),
            path,
        ));
        cases.push(DateAddCase::new(
            format!("SELECT {call}, COUNT(*) FROM {{T}} GROUP BY {call}"),
            path,
        ));
        cases.push(DateAddCase::new(
            format!("SELECT MAX({call}) FROM {{T}}"),
            path,
        ));
    }
    // A NULL argument returns NULL before a count beyond the limits is checked.
    cases.extend(
        [
            "SELECT ID, ADD_DAYS(C_DATE, C_DOUBLE * 1e300) FROM {T} WHERE C_DATE IS NULL",
            "SELECT ID, ADD_WEEKS(C_TS, C_DOUBLE * 1e300) FROM {T} WHERE C_TS IS NULL",
            "SELECT ID, ADD_HOURS(C_DATE, C_DOUBLE * 1e300) FROM {T} WHERE C_DATE IS NULL",
            "SELECT ID, ADD_MINUTES(C_TS, C_DOUBLE * 1e300) FROM {T} WHERE C_TS IS NULL",
        ]
        .map(|query| DateAddCase::new(query, Has(SCAN_FUNCTION))),
    );
    cases.extend(
        [
            "SELECT ID, ADD_DAYS(CASE WHEN ID > 2 THEN C_DATE END, 1) FROM {T}",
            "SELECT ID, ADD_DAYS(CASE WHEN ID > 2 THEN C_TS END, 1) FROM {T}",
        ]
        .map(|query| DateAddCase::new(query, Has(SCAN_FUNCTION))),
    );
    // A scalar over a split aggregate renders in Exasol's merge wrapper.
    cases.extend(
        [
            "SELECT ADD_DAYS(MAX(C_DATE), 1) FROM {T}",
            "SELECT ADD_DAYS(MAX(C_TS), 1) FROM {T}",
            "SELECT ADD_DAYS(MIN(C_DATE), 1) FROM {T}",
            "SELECT ADD_DAYS(MIN(C_TS), 1) FROM {T}",
        ]
        .map(|query| DateAddCase::new(query, Unchecked)),
    );
    cases
}

/// The literal is 100 nanoseconds after the result for `C_DATE` 2024-01-01, which the scan's whole
/// microseconds never equal.
fn finer_literal_cases() -> Vec<DateAddCase> {
    [
        "SELECT ID FROM {T} WHERE ADD_HOURS(C_DATE, 1) = TIMESTAMP '2024-01-01 01:00:00.0000001'",
        "SELECT ID FROM {T} WHERE TIMESTAMP '2024-01-01 01:00:00.0000001' = ADD_HOURS(C_DATE, 1)",
        "SELECT ID FROM {T} WHERE ADD_HOURS(C_DATE, 1) >= TIMESTAMP '2024-01-01 01:00:00.0000001'",
        "SELECT ID FROM {T} WHERE ADD_HOURS(C_DATE, 1) BETWEEN TIMESTAMP '2024-01-01 01:00:00.0000001' AND TIMESTAMP '2024-01-02 01:00:00'",
        "SELECT ID FROM {T} WHERE ADD_MINUTES(C_DATE, 60) IN (TIMESTAMP '2024-01-01 01:00:00.0000001')",
    ]
    .map(|query| DateAddCase::new(query, Has(SCAN_FUNCTION)))
    .into()
}

/// Arguments whose type the typed pass derives from unified branches or a date function, with
/// values before 1970 and near 9999-12-31.
fn derived_argument_cases() -> Vec<DateAddCase> {
    [
        "SELECT ID, ADD_DAYS(CASE WHEN ID > 2 THEN C_DATE ELSE DATE '1900-03-01' END, 1) FROM {T}",
        "SELECT ID, ADD_HOURS(COALESCE(C_TS, TIMESTAMP '9999-12-30 10:00:00.5'), 1) FROM {T}",
        "SELECT ID, ADD_MINUTES(COALESCE(C_DATE, DATE '1950-06-15'), 30) FROM {T}",
        "SELECT ID, ADD_WEEKS(GREATEST(C_TS, ADD_HOURS(C_DATE, 1)), 1) FROM {T}",
        "SELECT ID, ADD_HOURS(LEAST(C_TS, TIMESTAMP '1960-01-01 00:00:00.12'), 1) FROM {T}",
        "SELECT ID, ADD_DAYS(NULLIF(C_DATE, DATE '2024-01-01'), 1) FROM {T}",
        "SELECT ID, ADD_HOURS(NULLIF(C_DATE, C_TS), 1) FROM {T}",
        "SELECT ID, ADD_DAYS(DATE_TRUNC('month', C_DATE), 1) FROM {T}",
        "SELECT ID, ADD_HOURS(DATE_TRUNC('month', C_DATE), 1) FROM {T}",
        "SELECT ID, ADD_DAYS(DATE_TRUNC('month', COALESCE(C_DATE, DATE '2262-03-31')), -1) FROM {T}",
        "SELECT ID, ADD_DAYS(DATE_TRUNC('year', COALESCE(C_DATE, DATE '1700-07-15')), 1) FROM {T}",
        "SELECT ID, ADD_MINUTES(DATE_TRUNC('hour', C_TS), 5) FROM {T}",
        "SELECT ID, ADD_DAYS(TO_DATE(CASE WHEN ID > 2 THEN '1960-02-29' ELSE '9999-12-30' END, 'YYYY-MM-DD'), 1) FROM {T}",
        "SELECT ID FROM {T} WHERE ADD_DAYS(COALESCE(C_DATE, DATE '1900-01-01'), 1) > DATE '2024-01-03'",
        "SELECT ID FROM {T} WHERE ADD_DAYS(DATE_TRUNC('month', C_TS), 1) > DATE '2024-01-02'",
        // A literal finer than the unified TIMESTAMP(0), and two against a DATE, which compare as written.
        "SELECT ID FROM {T} WHERE ADD_DAYS(CASE WHEN ID > 2 THEN ADD_HOURS(C_DATE, 1) ELSE ADD_MINUTES(C_DATE, 1) END, 1) >= TIMESTAMP '2024-01-04 01:00:00.5'",
        "SELECT ID FROM {T} WHERE ADD_DAYS(C_DATE, 1) < TIMESTAMP '2024-01-04 00:00:00.5'",
        "SELECT ID FROM {T} WHERE ADD_DAYS(C_DATE, 1) = TIMESTAMP '2024-01-04 00:00:00.5'",
        "SELECT ID, ADD_DAYS(CASE WHEN ID > 6 THEN C_DATE ELSE C_TS END, 1) FROM {T}",
        "SELECT ID, ADD_DAYS(CASE WHEN ID > 6 THEN NULL WHEN ID > 2 THEN C_DATE ELSE C_TS END, 1) FROM {T}",
        "SELECT ID, ADD_HOURS(LEAST(C_DATE, C_TS), 1) FROM {T}",
        "SELECT ID, ADD_HOURS(TO_TIMESTAMP(CASE WHEN ID > 2 THEN '2024-01-01 10:00:00' ELSE '1960-01-01 00:00:00' END, 'YYYY-MM-DD HH24:MI:SS'), 1) FROM {T}",
    ]
    .map(|query| DateAddCase::new(query, Has(SCAN_FUNCTION)))
    .into()
}

/// Overflow past 9999-12-31 and underflow before 0001-01-01, which native Exasol raises.
fn error_cases() -> Vec<DateAddCase> {
    let mut cases = Vec::new();
    for call in [
        "ADD_DAYS(C_DATE, 3000000)",
        "ADD_WEEKS(C_DATE, 500000)",
        "ADD_DAYS(C_DATE, -800000)",
        "ADD_HOURS(C_DATE, ID * 1e15)",
        "ADD_MINUTES(C_DATE, ID * -1e15)",
        "ADD_HOURS(C_DATE, ID * 1e30)",
        "ADD_MINUTES(C_DATE, ID * -1e30)",
    ] {
        for query in [
            format!("SELECT ID, {call} FROM {{T}}"),
            format!("SELECT ID FROM {{T}} WHERE {call} IS NOT NULL"),
            format!("SELECT MAX({call}) FROM {{T}}"),
        ] {
            cases.push(DateAddCase::new(query, Has(SCAN_FUNCTION)));
        }
    }
    // Exasol fails a constant count beyond 36 digits of nanoseconds before it reads a row.
    cases.extend(
        [
            "SELECT ID, ADD_HOURS(C_DATE, 1e24) FROM {T}",
            "SELECT ID, ADD_MINUTES(C_DATE, -1e30) FROM {T}",
            "SELECT ID, ADD_HOURS(C_DATE, 1e30) FROM {T} WHERE C_DATE IS NULL",
        ]
        .map(|query| DateAddCase::new(query, Lacks(SCAN_FUNCTION))),
    );
    cases
}

fn mismatch(conn: &mut ExaConn, table: &str, case: &DateAddCase, expect: Expect) -> Option<String> {
    native_copy_mismatch(conn, table, NATIVE_COPY, &case.query, case.path, expect)
}

/// Scenario: The typed pass tells a DATE from a TIMESTAMP
/// Scenario: The typed pass derives each version's type for a version-dependent date form
/// Scenario: ADD_DAYS and ADD_WEEKS over a DATE return a DATE from the scan
/// Scenario: ADD_HOURS and ADD_MINUTES over a DATE return a timestamp from the scan
/// Scenario: The four functions over a TIMESTAMP keep its fractional seconds in the scan
/// Scenario: The scan rounds a fractional count as Exasol does
/// Scenario: A result outside Exasol's datetime range fails the query
/// Scenario: A timestamp filter compares at full precision
/// Scenario: A form the scan cannot match runs in Exasol
/// Scenario: The four functions render verbatim in the Exasol dialect
#[test]
fn date_add_functions_match_native() {
    let rows = row_cases()
        .into_iter()
        .chain(finer_literal_cases())
        .chain(derived_argument_cases())
        .map(|case| (case, Expect::Rows));
    let errors = error_cases().into_iter().map(|case| (case, Expect::Error));
    let cases: Vec<_> = rows.chain(errors).collect();
    assert_cases_match_native(&cases);
}

/// Under DOUBLE, Exasol adds the fraction of a count to a TIMESTAMP instead of rounding the count.
const DOUBLE_ARITHMETIC: &str = "TIMESTAMP_ARITHMETIC_BEHAVIOR = 'DOUBLE'";

const WHOLE_COUNTS: [&str; 6] = ["ID", "1", "-1", "C_BOOL", "NULL", "NULLIF(ID, 3)"];
const FRACTIONAL_COUNTS: [&str; 4] = ["C_DECIMAL_A", "C_DOUBLE", "0.5", "1.25"];

/// Each count added to or subtracted from `date`, in every operand order Exasol accepts.
fn day_arithmetic_expressions(date: &str, counts: &[&str]) -> Vec<String> {
    counts
        .iter()
        .flat_map(|count| {
            [
                format!("{date} + {count}"),
                format!("{count} + {date}"),
                format!("{date} - {count}"),
            ]
        })
        .collect()
}

fn filter_and_aggregate(expression: &str) -> [String; 2] {
    [
        format!("SELECT ID FROM {{T}} WHERE {expression} > TIMESTAMP '2024-01-01 18:00:00'"),
        format!("SELECT MAX({expression}) FROM {{T}}"),
    ]
}

fn day_arithmetic_row_cases() -> Vec<DateAddCase> {
    // Exasol folds an expression over a NULL literal, so it may not reach the scan.
    let path = |expression: &str| {
        if expression.split(' ').any(|operand| operand == "NULL") {
            Unchecked
        } else {
            Has(SCAN_FUNCTION)
        }
    };
    let mut expressions = day_arithmetic_expressions("C_DATE", &WHOLE_COUNTS);
    expressions.extend(day_arithmetic_expressions("C_DATE", &FRACTIONAL_COUNTS));
    expressions.extend(day_arithmetic_expressions("C_TS", &WHOLE_COUNTS));
    let mut cases: Vec<DateAddCase> = expressions
        .into_iter()
        .map(|expression| {
            DateAddCase::new(
                format!("SELECT ID, {expression} FROM {{T}}"),
                path(&expression),
            )
        })
        .collect();
    let mut repeated = day_arithmetic_expressions("C_DATE", &["ID", "0.5"]);
    repeated.extend(day_arithmetic_expressions("C_TS", &["ID"]));
    cases.extend(
        repeated
            .iter()
            .flat_map(|expression| filter_and_aggregate(expression))
            .map(|query| DateAddCase::new(query, Has(SCAN_FUNCTION))),
    );
    // The outer call runs in the scan only over an argument whose type the adapter derives.
    cases.extend([
        DateAddCase::new(
            "SELECT ID, ADD_HOURS(C_DATE + 1, 1) FROM {T}",
            Has("vs_add_hours(CAST(vs_add_days("),
        ),
        DateAddCase::new(
            "SELECT ID, ADD_DAYS(C_TS - 1, 1) FROM {T}",
            Has("vs_add_days(CAST(vs_add_days("),
        ),
        DateAddCase::new(
            "SELECT ID, C_DATE + (C_DATE - DATE '2024-01-01') FROM {T}",
            Has(SCAN_FUNCTION),
        ),
    ]);
    cases
}

/// The CASE over a column keeps Exasol from folding the expression.
fn day_arithmetic_range_error_cases() -> Vec<DateAddCase> {
    [
        ("DATE '9999-12-31'", "+ 1"),
        ("TIMESTAMP '9999-12-31 00:00:00'", "+ 1"),
        ("DATE '0001-01-01'", "- 1"),
        ("TIMESTAMP '0001-01-01 00:00:00'", "- 1"),
    ]
    .into_iter()
    .flat_map(|(limit, step)| {
        let expression = format!("CASE WHEN ID > 0 THEN {limit} END {step}");
        [
            format!("SELECT ID, {expression} FROM {{T}}"),
            format!("SELECT ID FROM {{T}} WHERE {expression} IS NOT NULL"),
        ]
    })
    .map(|query| DateAddCase::new(query, Has(SCAN_FUNCTION)))
    .collect()
}

fn fractional_timestamp_cases() -> Vec<DateAddCase> {
    let mut queries: Vec<String> = day_arithmetic_expressions("C_TS", &FRACTIONAL_COUNTS)
        .iter()
        .map(|expression| format!("SELECT ID, {expression} FROM {{T}}"))
        .collect();
    queries.extend(
        day_arithmetic_expressions("C_TS", &["0.5", "C_DOUBLE"])
            .iter()
            .flat_map(|expression| filter_and_aggregate(expression)),
    );
    queries.extend([
        "SELECT COUNT(*) FROM {T} GROUP BY C_TS + 0.5".to_string(),
        "SELECT C_TS + 0.5, COUNT(*) FROM {T} GROUP BY C_TS + 0.5".to_string(),
        "SELECT ID, ADD_DAYS(C_TS + 0.5, 1) FROM {T}".to_string(),
    ]);
    queries
        .into_iter()
        .map(|query| DateAddCase::new(query, Lacks(SCAN_FUNCTION)))
        .collect()
}

fn assert_cases_match_native(cases: &[(DateAddCase, Expect)]) {
    assert_cases_match_native_under(DEFAULT_SESSION, cases);
}

/// [`assert_cases_match_native`] in sessions that apply `setting`.
fn assert_cases_match_native_under(setting: &str, cases: &[(DateAddCase, Expect)]) {
    lakehouse_vs();
    let table = typed_table();
    let mut conn = exa_conn();
    create_native_copy(&mut conn, &table, TYPED_COLUMNS);

    let failures = case_failures(
        cases,
        || exa_session(setting),
        |conn, (case, expect)| mismatch(conn, &table, case, *expect),
    );

    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

fn expecting(
    expect: Expect,
    cases: Vec<DateAddCase>,
) -> impl Iterator<Item = (DateAddCase, Expect)> {
    cases.into_iter().map(move |case| (case, expect))
}

/// Scenario: A day count added to or subtracted from a date runs in the scan as ADD_DAYS
/// Scenario: The typed pass tells a DATE from a TIMESTAMP
#[test]
fn day_arithmetic_matches_native() {
    let cases: Vec<_> = expecting(Expect::Rows, day_arithmetic_row_cases())
        .chain(expecting(Expect::Error, day_arithmetic_range_error_cases()))
        .collect();
    assert_cases_match_native(&cases);

    let mut expressions = day_arithmetic_expressions("C_DATE", &["0.5"]);
    expressions.extend(day_arithmetic_expressions("C_TS", &["ID", "C_BOOL"]));
    let in_both_modes = expressions
        .iter()
        .map(|expression| format!("SELECT ID, {expression} FROM {{T}}"))
        .chain(["SELECT ID, ADD_DAYS(C_TS, 0.5) FROM {T}".to_string()])
        .map(|query| DateAddCase::new(query, Has(SCAN_FUNCTION)))
        .collect();
    let cases: Vec<_> = expecting(Expect::Rows, in_both_modes).collect();
    assert_cases_match_native_under(DOUBLE_ARITHMETIC, &cases);
}

/// Scenario: A count that may hold a fraction, added to a TIMESTAMP, runs in Exasol
#[test]
fn a_fractional_count_over_a_timestamp_follows_the_session_arithmetic() {
    let cases: Vec<_> = expecting(Expect::Rows, fractional_timestamp_cases()).collect();
    for mode in [DOUBLE_ARITHMETIC, DEFAULT_SESSION] {
        assert_cases_match_native_under(mode, &cases);
    }
}

/// Scenario: A GROUP BY key that adds a day count to a date splits without being selected
#[test]
fn a_day_arithmetic_group_key_splits() {
    let cases = [
        "C_TS + 1",
        "1 + C_TS",
        "C_TS - 1",
        "C_DATE + 1",
        "C_DATE + 0.5",
    ]
    .into_iter()
    .flat_map(|key| {
        [
            format!("SELECT COUNT(*) FROM {{T}} GROUP BY {key}"),
            format!("SELECT {key}, COUNT(*) FROM {{T}} GROUP BY {key}"),
        ]
    })
    .map(|query| DateAddCase::new(query, Split))
    .collect();
    let cases: Vec<_> = expecting(Expect::Rows, cases).collect();
    assert_cases_match_native(&cases);
}

/// Scenario: Date arithmetic that adds no day count runs in Exasol
#[test]
fn other_date_arithmetic_matches_native() {
    let in_exasol = [
        "C_TS - C_TS IS NOT NULL",
        "C_TS - C_DATE IS NOT NULL",
        "C_DATE + '1' > DATE '2024-01-02'",
    ]
    .map(|filter| DateAddCase::new(format!("SELECT ID FROM {{T}} WHERE {filter}"), Wrapper));
    let date_difference = DateAddCase::new(
        "SELECT ID FROM {T} WHERE C_DATE - C_DATE = 0",
        Has("\"filter\":\""),
    );
    let count_beyond_the_limit = DateAddCase::new(
        "SELECT ID, C_DATE + 10000000001 FROM {T}",
        Lacks(SCAN_FUNCTION),
    );
    let rows = in_exasol.into_iter().chain([date_difference]).collect();
    let cases: Vec<_> = expecting(Expect::Rows, rows)
        .chain(expecting(Expect::Error, vec![count_beyond_the_limit]))
        .collect();
    assert_cases_match_native(&cases);
}

/// Scenario: Addition and subtraction over a BOOLEAN run in Exasol
#[test]
fn boolean_arithmetic_runs_in_exasol() {
    let cases = ["C_BOOL + 1 > 1", "ID - C_BOOL > 1"]
        .map(|filter| DateAddCase::new(format!("SELECT ID FROM {{T}} WHERE {filter}"), Wrapper));
    let cases: Vec<_> = expecting(Expect::Rows, cases.into()).collect();
    assert_cases_match_native(&cases);
}

/// Scenario: A date before 1582-10-15 follows the proleptic Gregorian calendar in the scan
#[test]
fn date_add_before_the_gregorian_switch_follows_the_proleptic_calendar() {
    lakehouse_vs();
    let table = typed_table();
    let mut conn = exa_conn();
    let query =
        format!("SELECT ADD_DAYS(C_DATE, -200000) FROM {table} WHERE C_DATE = DATE '2024-01-01'");

    let expected = (NaiveDate::from_ymd_opt(2024, 1, 1).expect("a valid date")
        - Duration::days(200_000))
    .format("%Y-%m-%d")
    .to_string();
    let columns = conn.query_columns(&query);
    let returned: Vec<String> = columns[0].iter().map(value_to_string).collect();

    assert!(
        !returned.is_empty() && returned.iter().all(|date| *date == expected),
        "ADD_DAYS(2024-01-01, -200000) must return the proleptic Gregorian date {expected} in \
         every row, got {returned:?}"
    );
    let pushdown = isolated_pushdown_statement(&mut conn, &query);
    assert!(
        pushdown.contains("vs_add_days"),
        "the scan must compute ADD_DAYS: {pushdown}"
    );
}
