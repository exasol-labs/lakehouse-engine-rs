use super::*;
use crate::ExasolVersion;
use crate::test_support::*;
use crate::{
    CHECKED_FINITE_FN, CHECKED_INT_DIV_FN, SCAN_SQL_NESTING_CAP, SCAN_SQL_SIZE_BUDGET, SqlFragment,
    conjoin_scan_filters,
};
use serde_json::Value as Json;

fn columns() -> TypedColumns {
    typed_columns(&[
        ("D", ExasolType::Date),
        ("TS", ExasolType::timestamp(6)),
        ("TS0", ExasolType::timestamp(0)),
        ("TS1", ExasolType::timestamp(1)),
        ("TS3", ExasolType::timestamp(3)),
        ("TS7", ExasolType::timestamp(7)),
        ("TS9", ExasolType::timestamp(9)),
        (
            "LTZ",
            ExasolType::TimestampWithLocalTimeZone { precision: 6 },
        ),
        ("B", ExasolType::Boolean),
        ("F", ExasolType::DoublePrecision),
        ("G", ExasolType::DoublePrecision),
        ("N", ExasolType::decimal(9, 2)),
        ("I", ExasolType::decimal(9, 0)),
        ("I18", ExasolType::decimal(18, 0)),
        ("S", ExasolType::WIDEST_VARCHAR),
        ("S10", ExasolType::varchar(10)),
    ])
}

fn date_like(subject: Json) -> Json {
    like(subject, "2024%")
}

fn render(expr: &Json) -> Result<String, UdfError> {
    ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
        .render_expression(&ast(expr))
        .map(|fragment| fragment.sql)
}

fn inferred(expr: &Json) -> Inferred {
    ScanTyping::new(&columns(), ExasolVersion::Exasol2025).infer_type(&ast(expr))
}

/// Exasol converts these by the session's NLS settings: a date or non-integer number at a text
/// position, or text compared with a date or number.
#[test]
fn session_dependent_text_conversions_decline() {
    let mut cases: Vec<(String, Json)> = Vec::new();
    for source in ["D", "TS", "F", "N"] {
        let positions = [
            (
                "explicit CAST",
                cast_to(ExasolType::WIDEST_VARCHAR, col(source)),
            ),
            ("LIKE subject", date_like(col(source))),
            (
                "|| operand",
                scalar_fn("CONCAT", [col(source), str_lit("x")]),
            ),
            (
                "string-function argument",
                scalar_fn("UPPER", [col(source)]),
            ),
            (
                "nested",
                scalar_fn(
                    "SUBSTR",
                    [cast_to(ExasolType::WIDEST_VARCHAR, col(source)), num_lit(1)],
                ),
            ),
        ];
        cases.extend(positions.map(|(position, expr)| (format!("{source} as {position}"), expr)));
    }
    for (column, value) in [
        ("D", "2024-01-01"),
        ("TS", "2024-01-01"),
        ("N", "2024-01-01"),
        ("F", "2024-01-01"),
        ("I", "2024-01-01"),
        ("I", "3.5"),
        ("N", "3"),
    ] {
        cases.push((
            format!("{column} = '{value}'"),
            predicate_equal(col(column), str_lit(value)),
        ));
    }
    for (label, expr) in cases {
        assert!(
            render(&expr).is_err(),
            "{label} must decline, rendered {:?}",
            render(&expr)
        );
    }
}

/// A DOUBLE declines wherever Exasol converts it to text, so a rule that converted every
/// argument would decline the numeric positions too.
#[test]
fn only_string_positions_convert_to_text() {
    let cases = [
        (
            "SUBSTR start",
            scalar_fn("SUBSTR", [col("S"), col("F")]),
            true,
        ),
        (
            "SUBSTR length",
            scalar_fn("SUBSTR", [col("S"), num_lit(1), col("F")]),
            true,
        ),
        (
            "SUBSTR subject",
            scalar_fn("SUBSTR", [col("F"), num_lit(1)]),
            false,
        ),
        (
            "REPEAT count",
            scalar_fn("REPEAT", [col("S"), col("F")]),
            true,
        ),
        ("LEFT length", scalar_fn("LEFT", [col("S"), col("F")]), true),
        (
            "RIGHT length",
            scalar_fn("RIGHT", [col("S"), col("F")]),
            true,
        ),
        (
            "LPAD/2 length",
            scalar_fn("LPAD", [col("S"), col("F")]),
            true,
        ),
        (
            "LPAD/3 length",
            scalar_fn("LPAD", [col("S"), col("F"), str_lit("x")]),
            true,
        ),
        (
            "LPAD/3 fill",
            scalar_fn("LPAD", [col("S"), num_lit(5), col("F")]),
            false,
        ),
        (
            "RPAD/3 fill",
            scalar_fn("RPAD", [col("S"), num_lit(5), col("F")]),
            false,
        ),
        (
            "CONCAT second operand",
            scalar_fn("CONCAT", [str_lit("x"), col("F")]),
            false,
        ),
        (
            "REPLACE replacement",
            scalar_fn("REPLACE", [col("S"), str_lit("a"), col("F")]),
            false,
        ),
        (
            "INSTR substring",
            scalar_fn("INSTR", [col("S"), col("F")]),
            false,
        ),
        ("CHR code", scalar_fn("CHR", [col("F")]), true),
        ("UNICODECHR code", scalar_fn("UNICODECHR", [col("F")]), true),
        (
            "a string function under CHR",
            scalar_fn("CHR", [scalar_fn("LENGTH", [col("F")])]),
            false,
        ),
    ];
    for (position, expr, pushed) in cases {
        let rendered = render(&expr);
        assert_eq!(rendered.is_ok(), pushed, "{position}: {rendered:?}");
    }
}

#[test]
fn integer_and_text_sources_keep_their_pushdown() {
    assert_eq!(
        render(&cast_to(ExasolType::WIDEST_VARCHAR, col("I"))).unwrap(),
        r#"CAST(CAST(CAST("I" AS DECIMAL(38,0)) AS VARCHAR) AS VARCHAR)"#
    );
    assert_eq!(
        render(&date_like(col("I"))).unwrap(),
        r#"(CAST(CAST("I" AS DECIMAL(38,0)) AS VARCHAR) LIKE '2024%')"#
    );
    assert_eq!(
        render(&date_like(col("S"))).unwrap(),
        r#"(nullif("S", '') LIKE '2024%')"#
    );
    assert_eq!(
        render(&scalar_fn("UPPER", [col("I")])).unwrap(),
        r#"upper(CAST(CAST("I" AS DECIMAL(38,0)) AS VARCHAR))"#
    );
}

#[test]
fn a_computed_integer_converts_like_a_column() {
    let to_text = |expr| cast_to(ExasolType::WIDEST_VARCHAR, expr);
    let cases = [
        (
            "integer sum",
            to_text(scalar_fn("ADD", [col("I"), num_lit(2023)])),
            true,
        ),
        (
            "sum with a non-integer",
            to_text(scalar_fn("ADD", [col("I"), col("N")])),
            false,
        ),
        (
            "quotient",
            to_text(scalar_fn("FLOAT_DIV", [col("I"), num_lit(2)])),
            false,
        ),
        (
            "integer quotient",
            to_text(scalar_fn("DIV", [col("I"), num_lit(2)])),
            true,
        ),
        (
            "CASE over integers",
            to_text(searched_case([col("I"), num_lit(1)])),
            true,
        ),
        (
            "CASE over an integer and a boolean",
            to_text(searched_case([col("I"), col("B")])),
            false,
        ),
        (
            "ZEROIFNULL of an integer",
            scalar_fn(
                "CONCAT",
                [scalar_fn("ZEROIFNULL", [col("I")]), str_lit("x")],
            ),
            true,
        ),
        (
            "ZEROIFNULL of a decimal",
            scalar_fn(
                "CONCAT",
                [scalar_fn("ZEROIFNULL", [col("N")]), str_lit("x")],
            ),
            false,
        ),
        ("COUNT", to_text(count_star()), true),
        (
            "MIN of a date",
            scalar_fn(
                "CONCAT",
                [agg_item_expr("MIN", col("D"), false), str_lit("x")],
            ),
            false,
        ),
        (
            "EXTRACT YEAR",
            scalar_fn("CONCAT", [extract("YEAR", col("D")), str_lit("x")]),
            true,
        ),
        (
            "EXTRACT SECOND",
            scalar_fn("CONCAT", [extract("SECOND", col("TS")), str_lit("x")]),
            false,
        ),
        (
            "SECOND of a TIMESTAMP(0)",
            scalar_fn("CONCAT", [second(timestamp_cast(0)), str_lit("x")]),
            true,
        ),
        (
            "SECOND of a DATE, DECIMAL(2,0) on Exasol 2025",
            scalar_fn("CONCAT", [second(col("D")), str_lit("x")]),
            true,
        ),
    ];
    for (label, expr, pushed) in cases {
        let rendered = render(&expr);
        assert_eq!(rendered.is_ok(), pushed, "{label}: {rendered:?}");
    }
}

fn second(argument: Json) -> Json {
    scalar_fn("SECOND", [argument])
}

fn timestamp_cast(precision: u8) -> Json {
    cast_to(ExasolType::timestamp(precision), col("TS"))
}

/// Scenario: SECOND keeps the fraction of its argument's declared precision
#[test]
fn second_renders_the_fraction_of_its_argument_precision() {
    let cases = [
        (
            timestamp_cast(0),
            r#"CAST(date_part('second', CAST("TS" AS TIMESTAMP(0))) AS DECIMAL(2,0))"#,
            ExasolType::decimal(2, 0),
        ),
        (
            timestamp_cast(3),
            r#"CAST((CAST((date_part('microsecond', CAST("TS" AS TIMESTAMP(3))) / 1000) AS DECIMAL(5,0)) * CAST('0.001' AS DECIMAL(3,3))) AS DECIMAL(5,3))"#,
            ExasolType::decimal(5, 3),
        ),
        (
            col("TS"),
            r#"CAST((CAST(date_part('microsecond', "TS") AS DECIMAL(8,0)) * CAST('0.000001' AS DECIMAL(6,6))) AS DECIMAL(8,6))"#,
            ExasolType::decimal(8, 6),
        ),
        (
            col("TS1"),
            r#"CAST((CAST((date_part('microsecond', "TS1") / 100000) AS DECIMAL(3,0)) * CAST('0.1' AS DECIMAL(1,1))) AS DECIMAL(3,1))"#,
            ExasolType::decimal(3, 1),
        ),
        (
            col("TS7"),
            r#"CAST((CAST((date_part('nanosecond', "TS7") / 100) AS DECIMAL(9,0)) * CAST('0.0000001' AS DECIMAL(7,7))) AS DECIMAL(9,7))"#,
            ExasolType::decimal(9, 7),
        ),
        (
            timestamp_cast(9),
            r#"CAST((CAST(date_part('nanosecond', CAST("TS" AS TIMESTAMP(6))) AS DECIMAL(11,0)) * CAST('0.000000001' AS DECIMAL(9,9))) AS DECIMAL(11,9))"#,
            ExasolType::decimal(11, 9),
        ),
    ];
    for (argument, sql, ty) in cases {
        for expr in [second(argument.clone()), extract("SECOND", argument)] {
            assert_eq!(
                ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
                    .render_expression(&ast(&expr))
                    .unwrap(),
                SqlFragment::new(sql, Some(ty)),
                "{expr}"
            );
        }
    }
}

#[test]
fn second_of_a_date_takes_each_versions_type() {
    let whole = r#"CAST(date_part('second', "D") AS DECIMAL(2,0))"#;
    let cases = [
        (
            ExasolVersion::Exasol8,
            r#"CAST((CAST((date_part('microsecond', CAST("D" AS TIMESTAMP(3))) / 1000) AS DECIMAL(5,0)) * CAST('0.001' AS DECIMAL(3,3))) AS DECIMAL(5,3))"#,
            Some(ExasolType::decimal(5, 3)),
        ),
        (
            ExasolVersion::Exasol2025,
            whole,
            Some(ExasolType::decimal(2, 0)),
        ),
        (ExasolVersion::Unknown, whole, None),
    ];
    for (version, sql, ty) in cases {
        assert_eq!(
            ScanTyping::new(&columns(), version)
                .render_expression(&ast(&second(col("D"))))
                .unwrap(),
            SqlFragment::new(sql, ty),
            "{version:?}"
        );
    }
    assert!(
        ScanTyping::new(&columns(), ExasolVersion::Exasol8)
            .render_expression(&ast(&scalar_fn("CONCAT", [second(col("D")), str_lit("x")])))
            .is_err(),
        "DECIMAL(5,3) converts to text by the session's NLS settings"
    );
}

/// Scenario: SECOND keeps the fraction of its argument's declared precision
#[test]
fn second_takes_a_computed_arguments_type_from_the_typed_pass() {
    let coalesce = case_when([is_not_null(col("TS7"))], [col("TS7"), col("TS9")]);
    let cases = [
        (
            scalar_fn("DATE_TRUNC", [str_lit("minute"), col("TS")]),
            "microsecond",
            Some(ExasolType::decimal(8, 6)),
        ),
        (
            scalar_fn("ADD_MINUTES", [col("TS3"), num_lit(30)]),
            "microsecond",
            Some(ExasolType::decimal(5, 3)),
        ),
        (coalesce, "nanosecond", Some(ExasolType::decimal(11, 9))),
        (
            scalar_fn("DATE_TRUNC", [str_lit("month"), col("D")]),
            "second",
            Some(ExasolType::decimal(2, 0)),
        ),
    ];
    for (argument, unit, ty) in cases {
        let fragment = ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
            .render_expression(&ast(&second(argument)))
            .unwrap();
        assert!(
            fragment.sql.contains(&format!("date_part('{unit}'")),
            "{fragment:?}"
        );
        assert_eq!(fragment.ty, ty, "{fragment:?}");
    }
}

#[test]
fn second_over_any_other_argument_declines() {
    let local_time_zone = ExasolType::TimestampWithLocalTimeZone { precision: 6 };
    for version_dependent in [
        second(scalar_fn("TO_TIMESTAMP", [col("S"), str_lit("YYYY-MM-DD")])),
        second(case_when([is_not_null(col("TS"))], [col("TS"), col("D")])),
    ] {
        assert!(
            ScanTyping::new(&columns(), ExasolVersion::Unknown)
                .render_expression(&ast(&version_dependent))
                .is_err(),
            "{version_dependent} must decline on an unknown version"
        );
    }
    for expr in [
        second(col("S")),
        second(col("UNKNOWN")),
        second(cast_to(local_time_zone, col("TS"))),
        second(col("LTZ")),
        second(timestamp_cast(7)),
        extract("SECOND", col("D")),
    ] {
        assert!(render(&expr).is_err(), "{expr} must decline");
    }
}

#[test]
fn div_runs_in_the_scan_only_over_integer_operands() {
    let cases = [
        (
            "integer column and literal",
            scalar_fn("DIV", [col("I"), num_lit(2)]),
            true,
        ),
        (
            "two integer columns",
            scalar_fn("DIV", [col("I"), col("I18")]),
            true,
        ),
        (
            "NULL numerator",
            scalar_fn("DIV", [null_lit(), col("I")]),
            true,
        ),
        (
            "NULL divisor",
            scalar_fn("DIV", [col("I"), null_lit()]),
            true,
        ),
        (
            "nested integer sum",
            scalar_fn(
                "DIV",
                [scalar_fn("ADD", [col("I"), num_lit(1)]), num_lit(2)],
            ),
            true,
        ),
        (
            "scaled decimal numerator",
            scalar_fn("DIV", [col("N"), num_lit(2)]),
            false,
        ),
        (
            "scaled decimal divisor",
            scalar_fn("DIV", [col("I"), col("N")]),
            false,
        ),
        (
            "DOUBLE numerator",
            scalar_fn("DIV", [col("F"), num_lit(2)]),
            false,
        ),
        (
            "DOUBLE divisor",
            scalar_fn("DIV", [col("I"), col("F")]),
            false,
        ),
        (
            "text divisor",
            scalar_fn("DIV", [col("I"), col("S")]),
            false,
        ),
    ];
    for (label, expr, pushed) in cases {
        let rendered = render(&expr);
        assert_eq!(rendered.is_ok(), pushed, "{label}: {rendered:?}");
    }
    assert_eq!(
        render(&scalar_fn("DIV", [col("I"), num_lit(2)])).unwrap(),
        format!(r#"{CHECKED_INT_DIV_FN}(CAST("I" AS DECIMAL(9,0)), 2)"#)
    );
}

#[test]
fn a_boolean_column_converts_to_exasol_casing() {
    assert_eq!(
        render(&cast_to(ExasolType::WIDEST_VARCHAR, col("B"))).unwrap(),
        r#"CAST((CASE "B" WHEN TRUE THEN 'TRUE' WHEN FALSE THEN 'FALSE' ELSE NULL END) AS VARCHAR)"#
    );
    assert!(render(&cast_to(ExasolType::varchar(4), col("B"))).is_err());
    assert!(render(&cast_to(ExasolType::varchar(5), col("B"))).is_ok());
}

const B_AS_NUMBER: &str = r#"(CASE "B" WHEN TRUE THEN 1 WHEN FALSE THEN 0 END)"#;

#[test]
fn a_boolean_casts_to_decimal_as_one_or_zero() {
    assert_eq!(
        render(&cast_to(ExasolType::decimal(18, 0), col("B"))).unwrap(),
        format!("CAST({B_AS_NUMBER} AS DECIMAL(18,0))")
    );
    assert_eq!(
        render(&cast_to(ExasolType::DoublePrecision, col("B"))).unwrap(),
        r#"CAST("B" AS DOUBLE)"#
    );
    assert!(render(&cast_to(ExasolType::decimal(1, 0), col("B"))).is_ok());
    assert!(render(&cast_to(ExasolType::decimal(2, 2), col("B"))).is_err());
}

#[test]
fn a_boolean_compares_with_a_number_as_one_or_zero() {
    let cases = [
        (
            "literal",
            predicate_equal(col("B"), num_lit(2)),
            format!("({B_AS_NUMBER} = 2)"),
        ),
        (
            "column",
            compare("predicate_less", col("F"), col("B")),
            format!("({F_AS_NULL} < {B_AS_NUMBER})"),
        ),
        (
            "BETWEEN",
            between(col("B"), num_lit(0), col("N")),
            format!(r#"({B_AS_NUMBER} BETWEEN 0 AND "N")"#),
        ),
        (
            "IN over a number",
            in_list(col("I"), [bool_lit(true), num_lit(5)]),
            r#"("I" IN ((CASE TRUE WHEN TRUE THEN 1 WHEN FALSE THEN 0 END), 5))"#.to_string(),
        ),
        (
            "simple CASE",
            case_of(col("B"), [num_lit(1)], [bool_lit(true)]),
            format!("(CASE {B_AS_NUMBER} WHEN 1 THEN TRUE END)"),
        ),
        (
            "boolean against boolean",
            predicate_equal(col("B"), bool_lit(true)),
            r#"("B" = TRUE)"#.to_string(),
        ),
    ];
    for (label, expr, expected) in cases {
        assert_eq!(render(&expr).unwrap(), expected, "{label}");
    }
    assert!(
        render(&in_list(col("B"), [num_lit(0), num_lit(1)])).is_err(),
        "an IN over a BOOLEAN converts its numbers to BOOLEAN"
    );
}

#[test]
fn text_casts_to_shorter_or_ascii_varchar_unchecked_and_decline_char() {
    let ascii = ascii_varchar;
    let cases = [
        (
            "text to shorter VARCHAR",
            ExasolType::varchar(10),
            col("S"),
            true,
        ),
        ("text to ASCII", ascii(2_000_000), col("S"), true),
        ("text to CHAR", ExasolType::char(10), col("S"), false),
        (
            "integer to fitting VARCHAR",
            ExasolType::varchar(10),
            col("I"),
            true,
        ),
        ("integer to fitting ASCII", ascii(10), col("I"), true),
        (
            "integer to short VARCHAR",
            ExasolType::varchar(9),
            col("I"),
            false,
        ),
        ("integer to CHAR", ExasolType::char(10), col("I"), false),
        (
            "integer literal to fitting VARCHAR",
            ExasolType::varchar(6),
            num_lit(12345),
            true,
        ),
        (
            "integer literal to short VARCHAR",
            ExasolType::varchar(3),
            num_lit(12345),
            false,
        ),
    ];
    for (label, target, source, pushed) in cases {
        let rendered = render(&cast_to(target, source));
        assert_eq!(rendered.is_ok(), pushed, "{label}: {rendered:?}");
    }
    assert_eq!(
        render(&cast_to(ExasolType::varchar(10), col("S"))).unwrap(),
        r#"CAST(nullif("S", '') AS VARCHAR)"#
    );
}

#[test]
fn text_parsed_by_session_settings_declines() {
    let text = scalar_fn("CONCAT", [str_lit("2024-01-0"), col("I")]);
    for target in [
        ExasolType::Date,
        ExasolType::timestamp(3),
        ExasolType::DoublePrecision,
        ExasolType::decimal(10, 1),
    ] {
        assert!(render(&cast_to(target, text.clone())).is_err(), "{target}");
    }
    assert!(render(&cast_to(ExasolType::decimal(10, 0), text)).is_ok());
}

#[test]
fn a_comparison_without_text_conversion_is_untouched() {
    let filter = compare("predicate_less", col("D"), date_lit("2025-01-01"));
    assert_eq!(render(&filter).unwrap(), r#"("D" < DATE '2025-01-01')"#);
}

#[test]
fn a_digits_only_literal_against_an_integer_renders_as_the_number_it_reads_as() {
    let cases = [
        (
            "as many digits as the precision",
            predicate_equal(col("I"), str_lit("-999999999")),
            r#"("I" = -999999999)"#,
        ),
        (
            "leading zeros",
            predicate_equal(str_lit("007"), col("I")),
            r#"(7 = "I")"#,
        ),
        (
            "negative zero",
            predicate_equal(col("I"), str_lit("-0")),
            r#"("I" = 0)"#,
        ),
        (
            "IN",
            in_list(col("I"), [str_lit("1"), str_lit("-02")]),
            r#"("I" IN (1, -2))"#,
        ),
        (
            "BETWEEN",
            between(col("I"), str_lit("1"), str_lit("10")),
            r#"("I" BETWEEN 1 AND 10)"#,
        ),
        (
            "18 digits",
            predicate_equal(col("I18"), str_lit("123456789012345678")),
            r#"("I18" = 123456789012345678)"#,
        ),
    ];
    for (label, expr, expected) in cases {
        assert_eq!(render(&expr).unwrap(), expected, "{label}");
    }
    for literal in ["1234567890123456789", "", "-", "1-2"] {
        assert!(
            render(&predicate_equal(col("I18"), str_lit(literal))).is_err(),
            "'{literal}' is not a session-free integer"
        );
    }
}

#[test]
fn a_digits_only_literal_wider_than_the_integer_precision_declines() {
    let cases = [
        (
            "IN",
            in_list(col("I"), [str_lit("7"), str_lit("2147483648")]),
        ),
        (
            "comparison",
            predicate_equal(col("I"), str_lit("2147483648")),
        ),
        (
            "BETWEEN",
            between(col("I"), str_lit("1"), str_lit("-2147483648")),
        ),
    ];
    for (label, expr) in cases {
        assert!(render(&expr).is_err(), "{label} must decline");
    }
}

fn searched_case(results: [Json; 2]) -> Json {
    case_when([is_not_null(col("I"))], results)
}

#[test]
fn text_converted_implicitly_outside_a_comparison_declines() {
    let cases = [
        (
            "GREATEST",
            scalar_fn("GREATEST", [col("D"), str_lit("2024-01-02")]),
        ),
        ("LEAST", scalar_fn("LEAST", [col("F"), str_lit("1.5")])),
        (
            "NULLIF",
            scalar_fn("NULLIF", [col("D"), str_lit("2024-01-01")]),
        ),
        (
            "CASE result",
            searched_case([col("D"), str_lit("2024-01-02")]),
        ),
        (
            "simple CASE",
            case_of(col("D"), [str_lit("2024-01-01")], [num_lit(1), num_lit(0)]),
        ),
        (
            "date function",
            scalar_fn("DAYS_BETWEEN", [col("D"), str_lit("2024-01-01")]),
        ),
        ("arithmetic", scalar_fn("ADD", [col("I"), str_lit("1")])),
        (
            "numeric parameter",
            scalar_fn("SUBSTR", [col("S"), str_lit("2")]),
        ),
        ("EXTRACT", extract("YEAR", str_lit("2024-01-01"))),
        ("boolean operand", and([str_lit("TRUE"), bool_lit(true)])),
        ("SUM", agg_item("SUM", Some("S"), false)),
        ("AVG", agg_item("AVG", Some("S"), false)),
    ];
    for (label, expr) in cases {
        assert!(render(&expr).is_err(), "{label} must decline");
    }
}

#[test]
fn text_where_exasol_takes_text_keeps_its_pushdown() {
    let cases = [
        (
            "GREATEST over text",
            scalar_fn("GREATEST", [col("S"), str_lit("m")]),
        ),
        (
            "CASE over text and NULL",
            searched_case([str_lit("a"), null_lit()]),
        ),
        (
            "simple CASE over text",
            case_of(col("S"), [str_lit("a")], [num_lit(1), num_lit(0)]),
        ),
        (
            "DATE_TRUNC unit",
            scalar_fn("DATE_TRUNC", [str_lit("month"), col("TS")]),
        ),
        (
            "TO_DATE format",
            scalar_fn("TO_DATE", [col("S"), str_lit("YYYY-MM-DD")]),
        ),
        (
            "LPAD fill",
            scalar_fn("LPAD", [col("S"), num_lit(5), str_lit("x")]),
        ),
        (
            "integer and digits",
            predicate_equal(col("I"), str_lit("3")),
        ),
        (
            "text and date-shaped text",
            predicate_equal(col("S"), str_lit("2024-01-01")),
        ),
    ];
    for (label, expr) in cases {
        assert!(
            render(&expr).is_ok(),
            "{label} must render: {:?}",
            render(&expr)
        );
    }
}

#[test]
fn infer_type_types_what_the_scan_declines() {
    let date_text = scalar_fn("UPPER", [col("D")]);
    let cases = [
        (
            "CAST of a DATE to text",
            cast_to(ExasolType::varchar(30), col("D")),
            Some(ExasolType::varchar(30)),
        ),
        (
            "CASE of dates under a text condition",
            case_when(
                [predicate_equal(date_text.clone(), str_lit("X"))],
                [col("D"), date_lit("2024-01-01")],
            ),
            Some(ExasolType::Date),
        ),
        (
            "MAX over a CASE of timestamps under a text condition",
            agg_item_expr(
                "MAX",
                case_when([date_like(col("D"))], [col("TS3"), col("TS")]),
                false,
            ),
            Some(ExasolType::timestamp(6)),
        ),
        ("SUM over text", agg_item_expr("SUM", col("S"), false), None),
        (
            "EXTRACT SECOND of a DATE",
            extract("SECOND", col("D")),
            None,
        ),
        ("text of a DATE", date_text, None),
    ];
    for (label, node, expected) in cases {
        assert!(render(&node).is_err(), "{label} must decline in the scan");
        assert_eq!(
            ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
                .infer_type(&ast(&node))
                .exact(),
            expected,
            "{label}"
        );
    }
}

#[test]
fn a_scan_fragment_carries_the_column_or_cast_type_it_emits() {
    let typed = |expr: &Json| {
        ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
            .render_expression(&ast(expr))
            .unwrap()
            .ty
    };
    assert_eq!(typed(&col("D")), Some(ExasolType::Date));
    assert_eq!(
        typed(&cast_to(ExasolType::decimal(12, 0), col("I"))),
        Some(ExasolType::decimal(12, 0))
    );
    assert_eq!(typed(&scalar_fn("UPPER", [col("S")])), None);
}

#[test]
fn a_scan_fragment_of_a_sized_text_cast_is_any_text() {
    let fragment = ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
        .render_expression(&ast(&cast_to(ExasolType::varchar(20), col("S10"))));
    assert_eq!(fragment.unwrap().ty, Some(ExasolType::WIDEST_VARCHAR));
}

#[test]
fn an_exasol_fragment_keeps_its_cast_target_and_column_type() {
    let typed = |expr: &Json| {
        crate::ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
            .exasol_fragment(&ast(expr))
            .expect("the Exasol dialect renders the node")
    };
    assert_eq!(
        typed(&cast_to(ExasolType::char(3), col("S10"))),
        SqlFragment::new(r#"CAST("S10" AS CHAR(3))"#, Some(ExasolType::char(3)))
    );
    assert_eq!(typed(&col("N")).ty, Some(ExasolType::decimal(9, 2)));
    assert_eq!(typed(&null_lit()).ty, None);
}

/// DataFusion sums, averages, and deviates only numbers. Exasol also converts text by the
/// session's NLS settings and BOOLEAN to 1 or 0, so those run in Exasol.
#[test]
fn numeric_aggregates_take_only_numbers() {
    let numbers = [
        col("I"),
        col("N"),
        col("F"),
        scalar_fn("MULT", [col("I"), col("N")]),
        scalar_fn("SQRT", [col("I")]),
        scalar_fn("FLOAT_DIV", [col("I"), col("I")]),
        scalar_fn("LENGTH", [col("S")]),
        case_when([col("B")], [col("I"), col("N")]),
        cast_to(ExasolType::decimal(10, 2), col("I")),
    ];
    let not_numbers = [
        col("S"),
        col("B"),
        col("D"),
        col("TS"),
        col("UNKNOWN"),
        cast_to(ExasolType::varchar(30), col("I")),
        case_when([col("B")], [col("B"), bool_lit(false)]),
        scalar_fn("ADD", [col("D"), col("I")]),
        null_lit(),
    ];
    for name in ["SUM", "AVG", "STDDEV", "VAR_SAMP"] {
        for argument in &numbers {
            let expr = agg_item_expr(name, argument.clone(), false);
            assert!(render(&expr).is_ok(), "{expr} must stay in the scan");
        }
        for argument in &not_numbers {
            let expr = agg_item_expr(name, argument.clone(), false);
            assert!(render(&expr).is_err(), "{expr} must decline");
        }
    }
    for name in ["MIN", "MAX", "COUNT"] {
        for argument in [col("S"), null_lit()] {
            let expr = agg_item_expr(name, argument, false);
            assert!(render(&expr).is_ok(), "{expr} needs no number");
        }
    }
}

/// A function over integers that can return a fraction is a number, not an integer, so its text
/// still declines.
#[test]
fn a_fractional_function_of_integers_is_not_integer_text() {
    let fractional = [
        scalar_fn("SQRT", [col("I")]),
        scalar_fn("LN", [col("I")]),
        scalar_fn("ROUND", [col("N")]),
        scalar_fn("FLOAT_DIV", [col("I"), col("I")]),
    ];
    for function in fractional {
        let expr = cast_to(ExasolType::varchar(50), function);
        assert!(render(&expr).is_err(), "{expr} must decline");
    }
    let integer = cast_to(
        ExasolType::varchar(50),
        scalar_fn("MULT", [col("I"), col("I")]),
    );
    assert!(render(&integer).is_ok(), "{integer} is integer text");
}

fn type_of(expr: &Json) -> Inferred {
    let columns = columns();
    let typing = ScanTyping::new(&columns, ExasolVersion::Exasol2025);
    let ty = typing.infer_type(&ast(expr));
    // The pass that writes the SQL types every node it renders the same way.
    if let Ok((_, scan_type)) = typing.type_scan_tree(&ast(expr)) {
        assert_eq!(scan_type, ty, "{expr}");
    }
    ty
}

/// The scan SQL of `expr`, which must render.
fn scan_sql(expr: &Json) -> String {
    render(expr).unwrap_or_else(|err| panic!("{expr} must render: {err:?}"))
}

/// A `TIMESTAMP(precision)` whose values hold `digits` fractional digits.
const fn coarse(precision: u8, digits: u8) -> Inferred {
    Inferred::CoarseTimestamp { precision, digits }
}

const fn timestamp(precision: u8) -> Inferred {
    Inferred::Exact(ExasolType::timestamp(precision))
}

const fn integer(precision: u8) -> Inferred {
    Inferred::Exact(ExasolType::decimal(precision, 0))
}

/// `NULLIF(a, b)` as Exasol sends it: `CASE a WHEN b THEN NULL ELSE a END`.
fn nullif(a: Json, b: Json) -> Json {
    case_of(a.clone(), [b], [null_lit(), a])
}

#[test]
fn date_and_timestamp_types_follow_their_source() {
    let cases = [
        ("DATE column", col("D"), DATE),
        ("TIMESTAMP(6) column", col("TS"), timestamp(6)),
        ("TIMESTAMP(0) column", col("TS0"), timestamp(0)),
        ("TIMESTAMP(9) column", col("TS9"), timestamp(9)),
        (
            "LTZ column",
            col("LTZ"),
            Inferred::Exact(ExasolType::TimestampWithLocalTimeZone { precision: 6 }),
        ),
        ("DATE literal", date_lit("2024-01-01"), DATE),
        (
            "TIMESTAMP literal without a fraction",
            timestamp_lit("2024-01-01 00:00:00"),
            timestamp(0),
        ),
        (
            "TIMESTAMP literal with 3 digits",
            timestamp_lit("2024-01-01 00:00:00.123"),
            timestamp(3),
        ),
        (
            "TIMESTAMP literal with 7 digits",
            timestamp_lit("2024-01-01 00:00:00.1234567"),
            timestamp(7),
        ),
        ("CAST to DATE", cast_to(ExasolType::Date, col("TS")), DATE),
        (
            "CAST to TIMESTAMP(3)",
            cast_to(ExasolType::timestamp(3), col("D")),
            coarse(3, 0),
        ),
        (
            "ADD_DAYS over a DATE",
            scalar_fn("ADD_DAYS", [col("D"), col("I")]),
            DATE,
        ),
        (
            "ADD_WEEKS over a DATE",
            scalar_fn("ADD_WEEKS", [col("D"), num_lit(1)]),
            DATE,
        ),
        (
            "ADD_HOURS over a DATE",
            scalar_fn("ADD_HOURS", [col("D"), num_lit(1)]),
            timestamp(0),
        ),
        (
            "ADD_MINUTES over a DATE",
            scalar_fn("ADD_MINUTES", [col("D"), num_lit(1)]),
            timestamp(0),
        ),
        (
            "ADD_DAYS over a TIMESTAMP(6)",
            scalar_fn("ADD_DAYS", [col("TS"), num_lit(1)]),
            timestamp(6),
        ),
        (
            "ADD_HOURS over a TIMESTAMP(0)",
            scalar_fn("ADD_HOURS", [col("TS0"), num_lit(1)]),
            timestamp(0),
        ),
        (
            "ADD_MINUTES over a TIMESTAMP(9)",
            scalar_fn("ADD_MINUTES", [col("TS9"), num_lit(1)]),
            timestamp(9),
        ),
        (
            "ADD_DAYS over ADD_HOURS over a DATE",
            scalar_fn(
                "ADD_DAYS",
                [scalar_fn("ADD_HOURS", [col("D"), num_lit(1)]), num_lit(1)],
            ),
            timestamp(0),
        ),
        ("MIN of a DATE", agg_item_expr("MIN", col("D"), false), DATE),
        (
            "MAX of a TIMESTAMP",
            agg_item_expr("MAX", col("TS"), false),
            timestamp(6),
        ),
        (
            "CASE with NULL branches over a DATE",
            case_when([col("B"), col("B")], [col("D"), null_lit(), null_lit()]),
            DATE,
        ),
        (
            "CASE with a NULL branch over a TIMESTAMP",
            case_when([col("B")], [null_lit(), col("TS")]),
            timestamp(6),
        ),
        (
            "CASE over two dates",
            case_when([col("B")], [col("D"), date_lit("1900-03-01")]),
            DATE,
        ),
        (
            "CASE over a TIMESTAMP(6) and a TIMESTAMP(0)",
            case_when([col("B")], [col("TS0"), col("TS")]),
            timestamp(6),
        ),
        (
            "CASE over a TIMESTAMP and an LTZ",
            case_when([col("B")], [col("TS"), col("LTZ")]),
            Inferred::Unknown,
        ),
        (
            "CASE over a TIMESTAMP and a TO_TIMESTAMP",
            case_when(
                [col("B")],
                [
                    col("TS"),
                    scalar_fn("TO_TIMESTAMP", [col("S"), str_lit("YYYY")]),
                ],
            ),
            timestamp(9),
        ),
        (
            "GREATEST over two dates",
            scalar_fn("GREATEST", [col("D"), col("D")]),
            DATE,
        ),
        (
            "LEAST over a TIMESTAMP(3) and a TIMESTAMP(9)",
            scalar_fn("LEAST", [col("TS3"), col("TS9")]),
            timestamp(9),
        ),
        (
            "TIMESTAMP literals with 2 and 4 digits, whose values hold 2",
            scalar_fn(
                "GREATEST",
                [
                    timestamp_lit("2024-01-01 00:00:00.12"),
                    timestamp_lit("2024-01-01 00:00:00.1200"),
                ],
            ),
            Inferred::CoarseTimestamp {
                precision: 4,
                digits: 2,
            },
        ),
        (
            "NULLIF over a DATE and a TIMESTAMP",
            nullif(col("D"), col("TS")),
            DATE,
        ),
        (
            "NULLIF over a TIMESTAMP and a DATE",
            nullif(col("TS0"), col("D")),
            timestamp(0),
        ),
        (
            "DATE_TRUNC over a DATE",
            scalar_fn("DATE_TRUNC", [str_lit("month"), col("D")]),
            DATE,
        ),
        (
            "DATE_TRUNC over a TIMESTAMP(9)",
            scalar_fn("DATE_TRUNC", [str_lit("month"), col("TS9")]),
            coarse(9, 6),
        ),
        (
            "TO_DATE",
            scalar_fn("TO_DATE", [col("S"), str_lit("YYYY-MM-DD")]),
            DATE,
        ),
    ];
    for (label, expr, expected) in cases {
        assert_eq!(type_of(&expr), expected, "{label}");
    }
}

/// Scenario: An unknown Exasol version gives no form a version-dependent exact type
#[test]
fn version_dependent_forms_take_each_versions_type() {
    use ExasolVersion::{Exasol8, Exasol2025, Unknown};
    let to_timestamp = |argument| scalar_fn("TO_TIMESTAMP", [argument]);
    let partial = Inferred::Kind(Kind::Timestamp);
    let cases = [
        (
            "TO_TIMESTAMP over text",
            scalar_fn("TO_TIMESTAMP", [col("S"), str_lit("YYYY-MM-DD")]),
            [coarse(3, 0), coarse(9, 0), partial],
        ),
        (
            "TO_TIMESTAMP over text with FF6",
            scalar_fn(
                "TO_TIMESTAMP",
                [col("S"), str_lit("YYYY-MM-DD HH24:MI:SS.FF6")],
            ),
            [timestamp(3), coarse(9, 6), partial],
        ),
        (
            "TO_TIMESTAMP over text with FF9",
            scalar_fn(
                "TO_TIMESTAMP",
                [col("S"), str_lit("YYYY-MM-DD HH24:MI:SS.FF9")],
            ),
            [timestamp(3), timestamp(9), partial],
        ),
        (
            "TO_TIMESTAMP over a DATE",
            to_timestamp(col("D")),
            [timestamp(3), timestamp(0), partial],
        ),
        (
            "TO_TIMESTAMP over a TIMESTAMP(6)",
            to_timestamp(col("TS")),
            [timestamp(3), timestamp(6), partial],
        ),
        (
            "TO_TIMESTAMP over a TIMESTAMP of unproven precision",
            to_timestamp(to_timestamp(col("S"))),
            [timestamp(3), timestamp(9), partial],
        ),
        (
            "TO_TIMESTAMP over a TIMESTAMP(3)",
            to_timestamp(col("TS3")),
            [timestamp(3), timestamp(3), timestamp(3)],
        ),
        (
            "ADD_HOURS over a DATE",
            scalar_fn("ADD_HOURS", [col("D"), num_lit(1)]),
            [timestamp(3), timestamp(0), partial],
        ),
        (
            "ADD_DAYS over a TIMESTAMP of unproven precision",
            scalar_fn(
                "ADD_DAYS",
                [
                    scalar_fn("TO_TIMESTAMP", [col("S"), str_lit("YYYY-MM-DD")]),
                    num_lit(1),
                ],
            ),
            [coarse(3, 0), coarse(9, 0), partial],
        ),
        (
            "a TIMESTAMP literal with 6 digits",
            timestamp_lit("2024-01-01 00:00:00.123456"),
            [timestamp(3), timestamp(6), partial],
        ),
        (
            "a TIMESTAMP literal with 3 digits",
            timestamp_lit("2024-01-01 00:00:00.123"),
            [timestamp(3), timestamp(3), timestamp(3)],
        ),
        (
            "CASE over a DATE and a TIMESTAMP(0)",
            case_when([col("B")], [col("D"), col("TS0")]),
            [DATE, timestamp(0), Inferred::Unknown],
        ),
        (
            "CASE over a TIMESTAMP and a DATE",
            case_when([col("B")], [col("TS3"), col("D")]),
            [timestamp(3), timestamp(3), Inferred::Unknown],
        ),
        (
            "CASE over NULL, a DATE, and a TIMESTAMP",
            case_when([col("B"), col("B")], [null_lit(), col("D"), col("TS3")]),
            [DATE, timestamp(3), Inferred::Unknown],
        ),
        (
            "GREATEST over a DATE and a TIMESTAMP(6)",
            scalar_fn("GREATEST", [col("D"), col("TS")]),
            [DATE, timestamp(6), Inferred::Unknown],
        ),
        (
            "SECOND of a DATE",
            second(col("D")),
            [
                Inferred::Exact(ExasolType::decimal(5, 3)),
                Inferred::Exact(ExasolType::decimal(2, 0)),
                Inferred::Kind(Kind::Number),
            ],
        ),
    ];
    for (label, expr, expected) in cases {
        for (version, expected) in [Exasol8, Exasol2025, Unknown].into_iter().zip(expected) {
            assert_eq!(
                ScanTyping::new(&columns(), version).infer_type(&ast(&expr)),
                expected,
                "{label} on {version:?}"
            );
        }
    }
}

#[test]
fn exasol_8_brings_a_timestamp_after_a_date_to_the_date() {
    let expr = case_when([col("B")], [col("D"), col("TS3")]);
    let sql = ScanTyping::new(&columns(), ExasolVersion::Exasol8)
        .render_expression(&ast(&expr))
        .unwrap()
        .sql;
    assert_eq!(
        sql,
        r#"(CASE WHEN "B" THEN "D" ELSE CAST("TS3" AS DATE) END)"#
    );
}

#[test]
fn branches_of_integers_and_other_types_unify_as_exasol_does() {
    let cases = [
        (
            "CASE over DECIMAL(9,0) and DECIMAL(18,0)",
            case_when([col("B")], [col("I"), col("I18")]),
            integer(18),
        ),
        (
            "GREATEST over DECIMAL(9,0) and a 7-digit literal",
            scalar_fn("GREATEST", [num_lit(1234567), col("I")]),
            integer(9),
        ),
        (
            "NULLIF over DECIMAL(9,0) and DECIMAL(18,0)",
            nullif(col("I"), col("I18")),
            integer(9),
        ),
        (
            "CASE over an integer and a DECIMAL(9,2)",
            case_when([col("B")], [col("I"), col("N")]),
            Inferred::Kind(Kind::Number),
        ),
        (
            "CASE over DECIMAL(9,0) and a COUNT, which is DECIMAL(18,0)",
            case_when([col("B")], [col("I"), count_star()]),
            integer(18),
        ),
        (
            "CASE over two texts",
            case_when([col("B")], [col("S"), col("S10")]),
            Inferred::Kind(Kind::Text),
        ),
        (
            "CASE over two BOOLEANs",
            case_when([col("B")], [col("B"), bool_lit(false)]),
            BOOLEAN,
        ),
        (
            "CASE over a DATE and an integer",
            case_when([col("B")], [col("D"), col("I")]),
            Inferred::Unknown,
        ),
    ];
    for (label, expr, expected) in cases {
        assert_eq!(type_of(&expr), expected, "{label}");
    }
}

#[test]
fn a_double_branch_among_numbers_makes_the_union_double() {
    let double = Inferred::Exact(ExasolType::DoublePrecision);
    let cases = [
        (
            "COALESCE over a DOUBLE and an integer literal",
            case_when([is_not_null(col("F"))], [col("F"), num_lit(0)]),
            double,
        ),
        (
            "COALESCE over a DOUBLE and a decimal literal",
            case_when([is_not_null(col("F"))], [col("F"), num_lit("2.5")]),
            double,
        ),
        (
            "GREATEST over a DOUBLE and a DECIMAL(9,2)",
            scalar_fn("GREATEST", [col("F"), col("N")]),
            double,
        ),
        (
            "LEAST over a DOUBLE and a DOUBLE literal",
            scalar_fn(
                "LEAST",
                [col("F"), lit("literal_double", "1.0000000000000000e+01")],
            ),
            double,
        ),
        (
            "CASE over a DOUBLE and an integer literal",
            case_when([col("B")], [col("F"), num_lit(1)]),
            double,
        ),
        (
            "GREATEST over an integer, a DECIMAL(9,2), and a DOUBLE",
            scalar_fn("GREATEST", [col("I"), col("N"), col("F")]),
            double,
        ),
        (
            "CASE over NULL and a DOUBLE",
            case_when([col("B")], [null_lit(), col("F")]),
            double,
        ),
        (
            "CASE over a DOUBLE and a DATE",
            case_when([col("B")], [col("F"), col("D")]),
            Inferred::Unknown,
        ),
    ];
    for (label, expr, expected) in cases {
        assert_eq!(type_of(&expr), expected, "{label}");
    }
}

#[test]
fn an_integer_branch_union_converts_to_text_by_its_widest_precision() {
    let union = || case_when([col("B")], [col("I"), num_lit(1)]);
    assert!(render(&cast_to(ExasolType::varchar(10), union())).is_ok());
    assert!(render(&cast_to(ExasolType::varchar(9), union())).is_err());
}

#[test]
fn timestamp_branches_cast_to_the_unit_holding_their_unified_precision() {
    let cases = [
        (
            case_when([col("B")], [col("TS0"), col("TS3")]),
            r#"(CASE WHEN "B" THEN CAST("TS0" AS TIMESTAMP(3)) ELSE CAST("TS3" AS TIMESTAMP(3)) END)"#,
        ),
        (
            case_when([col("B")], [col("TS3"), null_lit()]),
            r#"(CASE WHEN "B" THEN CAST("TS3" AS TIMESTAMP(3)) ELSE NULL END)"#,
        ),
        (
            case_when([col("B")], [col("D"), date_lit("2024-01-01")]),
            r#"(CASE WHEN "B" THEN "D" ELSE DATE '2024-01-01' END)"#,
        ),
        (
            case_when([col("B"), col("B")], [col("D"), col("TS3"), null_lit()]),
            r#"(CASE WHEN "B" THEN CAST("D" AS TIMESTAMP(3)) WHEN "B" THEN CAST("TS3" AS TIMESTAMP(3)) ELSE NULL END)"#,
        ),
        (
            case_when([col("B")], [col("D"), col("LTZ")]),
            r#"(CASE WHEN "B" THEN "D" ELSE "LTZ" END)"#,
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(render(&expr).unwrap(), expected);
    }
    let greatest = scalar_fn("GREATEST", [col("TS0"), col("TS")]);
    assert!(
        render(&greatest)
            .unwrap()
            .contains(r#"greatest(CAST("TS0" AS TIMESTAMP(6)), CAST("TS" AS TIMESTAMP(6)))"#)
    );
    let least = scalar_fn("LEAST", [col("D"), col("TS")]);
    assert!(
        render(&least)
            .unwrap()
            .contains(r#"least(CAST("D" AS TIMESTAMP(6)), CAST("TS" AS TIMESTAMP(6)))"#)
    );
}

/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
#[test]
fn date_trunc_computes_on_calendar_fields() {
    let trunc = |unit: &str, source: &str| format!("vs_date_trunc('{unit}', {source})");
    let cases = [
        ("day", "D", r#""D""#.to_string()),
        ("MICROSECONDS", "D", r#""D""#.to_string()),
        ("month", "D", trunc("month", r#""D""#)),
        ("Mon", "D", trunc("month", r#""D""#)),
        ("quarter", "D", trunc("quarter", r#""D""#)),
        ("YEAR", "D", trunc("year", r#""D""#)),
        ("hour", "TS", r#"date_trunc('hour', "TS")"#.to_string()),
        ("day", "TS0", r#"date_trunc('day', "TS0")"#.to_string()),
        ("month", "TS", trunc("month", r#""TS""#)),
        ("year", "TS3", trunc("year", r#""TS3""#)),
        ("month", "TS9", trunc("month", r#""TS9""#)),
    ];
    for (unit, source, expected) in cases {
        assert_eq!(
            render(&scalar_fn("DATE_TRUNC", [str_lit(unit), col(source)])).unwrap(),
            expected,
            "DATE_TRUNC('{unit}', {source})"
        );
    }
    // A TIMESTAMP(9) whose values hold no fraction computes below nanoseconds.
    let coarse = scalar_fn("TO_TIMESTAMP", [col("S"), str_lit("YYYY-MM-DD")]);
    let sql = render(&scalar_fn("DATE_TRUNC", [str_lit("month"), coarse])).unwrap();
    assert!(sql.starts_with("vs_date_trunc('month', "), "{sql}");
}

/// Scenario: DATE_TRUNC runs in Exasol for a unit or source the scan cannot match
#[test]
fn date_trunc_declines_what_the_scan_cannot_match() {
    let cases = [
        ("week", scalar_fn("DATE_TRUNC", [str_lit("week"), col("D")])),
        (
            "week",
            scalar_fn("DATE_TRUNC", [str_lit("WEEK"), col("TS")]),
        ),
        (
            "decade",
            scalar_fn("DATE_TRUNC", [str_lit("decade"), col("TS")]),
        ),
        (
            "century",
            scalar_fn("DATE_TRUNC", [str_lit("century"), col("D")]),
        ),
        (
            "millennium",
            scalar_fn("DATE_TRUNC", [str_lit("millennium"), col("TS9")]),
        ),
        (
            "unit Exasol rejects",
            scalar_fn("DATE_TRUNC", [str_lit("months"), col("D")]),
        ),
        (
            "unit that is no literal",
            scalar_fn("DATE_TRUNC", [col("S"), col("D")]),
        ),
        (
            "local-time-zone source",
            scalar_fn("DATE_TRUNC", [str_lit("month"), col("LTZ")]),
        ),
    ];
    for (label, expr) in cases {
        assert!(
            render(&expr).is_err(),
            "DATE_TRUNC over a {label} must decline"
        );
    }
}

/// Scenario: TRUNC and ROUND run in the scan only over numbers
#[test]
fn trunc_and_round_push_only_over_numbers() {
    for name in ["TRUNC", "ROUND"] {
        for source in ["D", "TS", "TS9", "LTZ"] {
            assert!(
                render(&scalar_fn(name, [col(source)])).is_err(),
                "{name}({source}) must decline"
            );
        }
        assert!(
            render(&scalar_fn(name, [col("D"), str_lit("MM")])).is_err(),
            "{name}(D, 'MM') must decline"
        );
        assert_eq!(
            render(&scalar_fn(name, [col("N"), num_lit(1)])).unwrap(),
            format!(r#"{}("N", 1)"#, name.to_lowercase())
        );
    }
}

#[test]
fn trunc_and_round_push_only_with_a_whole_number_literal_digit_count() {
    let declined = [
        ("DECIMAL column", col("I")),
        ("cast column", cast_to(ExasolType::decimal(18, 0), col("I"))),
        ("fractional literal", num_lit("1.5")),
        ("DOUBLE literal", lit("literal_double", "2")),
        ("literal above 36", num_lit("37")),
        ("literal below -36", num_lit("-37")),
        ("literal beyond 32 bits", num_lit("3000000000")),
    ];
    for name in ["TRUNC", "ROUND"] {
        let function = name.to_lowercase();
        for value in ["N", "F"] {
            for (label, places) in &declined {
                assert!(
                    render(&scalar_fn(name, [col(value), places.clone()])).is_err(),
                    "{name}({value}) by a {label} must decline"
                );
            }
        }
        assert_eq!(
            render(&scalar_fn(name, [col("N")])).unwrap(),
            format!(r#"{function}("N")"#)
        );
        for places in ["2", "-2", "36", "-36"] {
            assert_eq!(
                render(&scalar_fn(name, [col("N"), num_lit(places)])).unwrap(),
                format!(r#"{function}("N", {places})"#)
            );
        }
    }
}

#[test]
fn rounding_an_integer_computes_in_decimal_and_stays_an_integer() {
    // 45 digits exceed Exasol's 36, so the product is an integer of unknown precision.
    let product = scalar_fn(
        "MULT",
        [col("I18"), scalar_fn("MULT", [col("I18"), col("I")])],
    );
    for (name, function) in [
        ("TRUNC", "trunc"),
        ("ROUND", "round"),
        ("FLOOR", "floor"),
        ("CEIL", "ceil"),
    ] {
        let rounded = scalar_fn(name, [col("I")]);
        assert_eq!(
            render(&rounded).unwrap(),
            format!(r#"{function}(CAST("I" AS DECIMAL(9,0)))"#)
        );
        assert!(inferred(&rounded).is_integer(), "{name} of an integer");
        assert_eq!(
            render(&scalar_fn(name, [product.clone()])).unwrap(),
            format!(
                r#"{function}(CAST({} AS DECIMAL(36,0)))"#,
                render(&product).unwrap()
            )
        );
        for other in ["N", "F"] {
            let rounded = scalar_fn(name, [col(other)]);
            assert!(
                !render(&rounded).unwrap().contains("DECIMAL"),
                "{name}({other})"
            );
            assert!(!inferred(&rounded).is_integer(), "{name}({other})");
        }
    }
}

#[test]
fn a_date_part_function_takes_its_fixed_native_type() {
    for source in ["D", "TS", "TS0", "TS9"] {
        for (name, ty) in [
            ("YEAR", integer(4)),
            ("MONTH", integer(2)),
            ("DAY", integer(2)),
            ("HOUR", integer(2)),
            ("MINUTE", integer(2)),
            ("WEEK", integer(2)),
        ] {
            assert_eq!(
                type_of(&scalar_fn(name, [col(source)])),
                ty,
                "{name}({source})"
            );
        }
        for (field, ty) in [
            ("YEAR", integer(4)),
            ("MONTH", integer(2)),
            ("DAY", integer(2)),
            ("HOUR", integer(2)),
            ("MINUTE", integer(2)),
        ] {
            assert_eq!(
                type_of(&extract(field, col(source))),
                ty,
                "EXTRACT({field} FROM {source})"
            );
        }
    }
}

#[test]
fn date_and_timestamp_text_conversion_declines() {
    let sources = [
        col("D"),
        col("TS"),
        date_lit("2024-01-01"),
        timestamp_lit("2024-01-01 00:00:00"),
        scalar_fn("ADD_DAYS", [col("D"), num_lit(1)]),
    ];
    for source in sources {
        for expr in [
            cast_to(ExasolType::WIDEST_VARCHAR, source.clone()),
            date_like(source.clone()),
            scalar_fn("CONCAT", [source.clone(), str_lit("x")]),
            scalar_fn("UPPER", [source.clone()]),
        ] {
            assert!(render(&expr).is_err(), "{expr} must decline");
        }
    }
}

#[test]
fn a_boolean_date_addition_count_renders_as_one_or_zero() {
    let expr = scalar_fn("ADD_DAYS", [col("D"), col("B")]);
    assert_eq!(
        render(&expr).unwrap(),
        r#"vs_add_days(CAST("D" AS DATE), (CASE "B" WHEN TRUE THEN 1 WHEN FALSE THEN 0 END))"#
    );
}

#[test]
fn unmatched_date_addition_forms_decline() {
    let mut cases = Vec::new();
    for name in ["ADD_DAYS", "ADD_WEEKS", "ADD_HOURS", "ADD_MINUTES"] {
        let first_arguments = [
            ("TIMESTAMP WITH LOCAL TIME ZONE", col("LTZ")),
            ("text", col("S")),
            ("text literal", str_lit("2024-01-01")),
            ("NULL literal", null_lit()),
            ("a number", col("I")),
            ("a BOOLEAN", col("B")),
            (
                "CASE over a DATE and a TIMESTAMP WITH LOCAL TIME ZONE",
                case_when([col("B")], [col("D"), col("LTZ")]),
            ),
            ("TO_DATE without a format", scalar_fn("TO_DATE", [col("S")])),
            ("an unknown column", col("UNKNOWN")),
        ];
        for (label, first) in first_arguments {
            cases.push((
                format!("{name} over {label}"),
                scalar_fn(name, [first, num_lit(1)]),
            ));
        }
        for (label, count) in [
            ("text", col("S")),
            ("a DATE", col("D")),
            ("a TIMESTAMP", col("TS")),
            (
                "an exact literal of 1e30",
                lit("literal_exactnumeric", "1000000000000000000000000000000"),
            ),
            (
                "a DOUBLE literal of 1e30",
                lit("literal_double", "1.0000000000000000e+30"),
            ),
            (
                "a DOUBLE literal of -1e30",
                lit("literal_double", "-1.0000000000000000e+30"),
            ),
            (
                "an exact literal just above 1e10",
                lit("literal_exactnumeric", "10000000001"),
            ),
        ] {
            cases.push((
                format!("{name} with {label} as the count"),
                scalar_fn(name, [col("D"), count]),
            ));
        }
    }
    for (label, expr) in cases {
        assert!(
            render(&expr).is_err(),
            "{label} must decline, rendered {:?}",
            render(&expr)
        );
    }
}

#[test]
fn a_date_addition_computes_in_the_unit_that_holds_its_argument() {
    let cases = [
        (
            col("TS0"),
            format!("vs_add_days({}, 1)", narrowed(r#""TS0""#, 6)),
        ),
        (
            col("TS"),
            format!("vs_add_days({}, 1)", narrowed(r#""TS""#, 6)),
        ),
        // Its value holds 1 digit, so it computes in microseconds, not the 7 digits it spells.
        (
            timestamp_lit("2024-01-01 00:00:00.1000000"),
            format!(
                "vs_add_days({}, 1)",
                narrowed(
                    "arrow_cast('2024-01-01 00:00:00.1000000', 'Timestamp(Microsecond, None)')",
                    6
                )
            ),
        ),
    ];
    for (argument, expected) in cases {
        assert_eq!(
            render(&scalar_fn("ADD_DAYS", [argument, num_lit(1)])).unwrap(),
            expected
        );
    }
}

const TIME_BETWEEN_FUNCTIONS: [&str; 3] = ["HOURS_BETWEEN", "MINUTES_BETWEEN", "SECONDS_BETWEEN"];

/// `inner` cast to `TIMESTAMP(precision)`.
fn narrowed(inner: &str, precision: u8) -> String {
    format!("CAST({inner} AS TIMESTAMP({precision}))")
}

/// The DECIMAL count of `timestamp`, the SQL of a TIMESTAMP at the unit of its digits.
fn count(timestamp: &str) -> String {
    format!("CAST(CAST({timestamp} AS BIGINT) AS DECIMAL(19,0))")
}

fn render_time_between(function: &str, version: ExasolVersion, arguments: [Json; 2]) -> String {
    ScanTyping::new(&columns(), version)
        .render_expression(&ast(&scalar_fn(function, arguments)))
        .unwrap_or_else(|err| panic!("{function} must render: {err:?}"))
        .sql
}

/// Scenario: HOURS_BETWEEN and MINUTES_BETWEEN divide the exact difference by the scale, then by the unit
/// Scenario: SECONDS_BETWEEN returns an exact decimal at the larger declared precision
#[test]
fn time_between_converts_the_exact_difference_once() {
    let d = format!(
        "(({} * 1000) - {})",
        count(&narrowed(r#""TS3""#, 3)),
        count(&narrowed(r#""TS""#, 6))
    );
    let expected = [
        format!("((CAST({d} AS DOUBLE) / 1000000) / 3600)"),
        format!("((CAST({d} AS DOUBLE) / 1000000) / 60)"),
        format!("CAST(({d} * CAST('0.000001' AS DECIMAL(6,6))) AS DECIMAL(18,6))"),
    ];
    for (function, expected) in TIME_BETWEEN_FUNCTIONS.into_iter().zip(expected) {
        let sql = render_time_between(function, ExasolVersion::Exasol2025, [col("TS3"), col("TS")]);
        assert_eq!(sql, expected, "{function}");
    }
}

/// Scenario: A time difference counts each argument in its own unit
/// Scenario: A time difference takes its scale from the declared precisions
#[test]
fn time_between_counts_each_argument_in_its_own_unit() {
    use ExasolVersion::{Exasol8, Exasol2025};
    let without_fraction = scalar_fn("TO_TIMESTAMP", [col("S"), str_lit("YYYY-MM-DD HH24:MI:SS")]);
    let ts0 = count(&narrowed(r#""TS0""#, 0));
    let date = count(r#"CAST("D" AS TIMESTAMP(0))"#);
    let ts3 = count(&narrowed(r#""TS3""#, 3));
    let ts1 = count(&narrowed(r#""TS1""#, 3));
    let ts6 = count(&narrowed(r#""TS""#, 6));
    let ts7 = count(r#"CAST("TS7" AS TIMESTAMP(9))"#);
    let ts9 = count(r#"CAST("TS9" AS TIMESTAMP(9))"#);
    let micro_literal =
        |value: &str| format!("arrow_cast('{value}', 'Timestamp(Microsecond, None)')");
    // (label, version, arguments, exact difference, scale)
    let cases = [
        (
            "both in seconds",
            Exasol2025,
            [col("TS0"), col("TS0")],
            format!("({ts0} - {ts0})"),
            0,
        ),
        (
            "two DATEs in seconds",
            Exasol2025,
            [col("D"), col("D")],
            format!("({date} - {date})"),
            0,
        ),
        (
            "the DATE's second count multiplied",
            Exasol2025,
            [col("D"), col("TS")],
            format!("(({date} * 1000000) - {ts6})"),
            6,
        ),
        (
            "the microsecond count multiplied",
            Exasol2025,
            [col("TS"), col("TS9")],
            format!("(({ts6} * 1000) - {ts9})"),
            9,
        ),
        (
            "both millisecond counts divided",
            Exasol2025,
            [col("TS1"), col("TS1")],
            format!("(vs_checked_int_div({ts1}, 100) - vs_checked_int_div({ts1}, 100))"),
            1,
        ),
        (
            "the microsecond count multiplied and the nanosecond count divided",
            Exasol2025,
            [col("TS"), col("TS7")],
            format!("(({ts6} * 10) - vs_checked_int_div({ts7}, 100))"),
            7,
        ),
        (
            "the literal's nanosecond count divided",
            Exasol2025,
            [col("TS"), timestamp_lit("2024-01-01 00:00:00.12345678")],
            format!(
                "(({ts6} * 100) - vs_checked_int_div({}, 10))",
                count(
                    "CAST(arrow_cast('2024-01-01 00:00:00.12345678', 'Timestamp(Nanosecond, None)') AS TIMESTAMP(9))"
                )
            ),
            8,
        ),
        (
            "a TIMESTAMP(9) whose values hold 0 digits, counted in seconds",
            Exasol2025,
            [col("TS"), without_fraction],
            format!(
                "(({ts6} * 1000) - ({} * 1000000000))",
                count(&narrowed(
                    r#"vs_to_timestamp(nullif("S", ''), '%Y-%m-%d %H:%M:%S', 0)"#,
                    0
                ))
            ),
            9,
        ),
        (
            "a literal spelling 9 digits whose value holds 1, counted in milliseconds",
            Exasol2025,
            [timestamp_lit("9999-12-31 00:00:00.500000000"), col("TS")],
            format!(
                "(({} * 1000000) - ({ts6} * 1000))",
                count(&narrowed(
                    &micro_literal("9999-12-31 00:00:00.500000000"),
                    3
                ))
            ),
            9,
        ),
        (
            "Exasol 8, which types a 6-digit literal as TIMESTAMP(3)",
            Exasol8,
            [col("TS3"), timestamp_lit("2024-01-01 00:00:00.123456")],
            format!(
                "({ts3} - {})",
                count(&narrowed(&micro_literal("2024-01-01 00:00:00.123456"), 3))
            ),
            3,
        ),
    ];
    for (label, version, arguments, difference, scale) in cases {
        let sql = render_time_between("SECONDS_BETWEEN", version, arguments);
        assert!(
            sql.starts_with(&format!("CAST(({difference} "))
                || sql.starts_with(&format!("CAST({difference} ")),
            "{label}: {sql}"
        );
        let decimal = format!("AS DECIMAL({},{scale}))", 12 + scale);
        assert!(sql.ends_with(&decimal), "{label}: scale {scale}: {sql}");
    }
}

#[test]
fn time_between_over_an_argument_of_unknown_precision_declines() {
    let cases = [
        (ExasolVersion::Exasol2025, col("LTZ")),
        (
            ExasolVersion::Unknown,
            timestamp_lit("2024-01-01 00:00:00.123456"),
        ),
    ];
    for (version, unknown) in cases {
        for function in TIME_BETWEEN_FUNCTIONS {
            for arguments in [[col("TS"), unknown.clone()], [unknown.clone(), col("TS")]] {
                let expr = scalar_fn(function, arguments);
                let err = ScanTyping::new(&columns(), version)
                    .render_expression(&ast(&expr))
                    .expect_err(&format!("{expr} must decline on {version:?}"));
                assert!(
                    err.to_string().contains(function),
                    "the decline must name the expression: {err}"
                );
            }
        }
    }
}

#[test]
fn overprecise_timestamp_literal_is_floored_to_the_column_precision() {
    let lit = || timestamp_lit("2025-06-01 00:00:00.123500");
    let floor = scan_sql(&timestamp_lit("2025-06-01 00:00:00.123"));
    let column = r#""TS3""#;
    for (op, mirrored, want_op, want_right) in [
        ("predicate_equal", false, "<>", column),
        ("predicate_notequal", false, "=", column),
        ("predicate_less", false, "<=", floor.as_str()),
        ("predicate_lessequal", false, "<=", floor.as_str()),
        ("predicate_greater", false, ">", floor.as_str()),
        ("predicate_greaterequal", false, ">", floor.as_str()),
        ("predicate_less", true, ">", floor.as_str()),
        ("predicate_greaterequal", true, "<=", floor.as_str()),
    ] {
        let filter = if mirrored {
            compare(op, lit(), col("TS3"))
        } else {
            compare(op, col("TS3"), lit())
        };
        assert_eq!(
            scan_sql(&filter),
            format!("({column} {want_op} {want_right})"),
            "{op} mirrored={mirrored}"
        );
    }
}

#[test]
fn timestamp_literal_within_the_operand_precision_is_unchanged() {
    for (column, value) in [
        ("TS3", "2025-06-01 00:00:00.123000"),
        ("TS", "2025-06-01 00:00:00.123456"),
        ("TS9", "2025-06-01 00:00:00.123456789"),
        ("TS0", "2025-06-01 00:00:00"),
    ] {
        let literal = timestamp_lit(value);
        assert_eq!(
            scan_sql(&predicate_equal(col(column), literal.clone())),
            format!(r#"("{column}" = {})"#, scan_sql(&literal)),
            "{column} = {value}"
        );
    }
}

#[test]
fn between_and_in_with_an_overprecise_timestamp_expand_to_floored_comparisons() {
    let fits = || timestamp_lit("2025-06-01 00:00:00.122");
    let over = || timestamp_lit("2025-06-01 00:00:00.123500");
    let fits_sql = scan_sql(&fits());
    let floor_sql = scan_sql(&timestamp_lit("2025-06-01 00:00:00.123"));

    assert_eq!(
        scan_sql(&between(col("TS3"), fits(), over())),
        format!(r#"(("TS3" >= {fits_sql}) AND ("TS3" <= {floor_sql}))"#)
    );
    assert_eq!(
        scan_sql(&in_list(col("TS3"), [over(), fits()])),
        format!(r#"(("TS3" <> "TS3") OR ("TS3" = {fits_sql}))"#)
    );
    assert_eq!(
        scan_sql(&in_list(col("TS3"), [fits()])),
        format!(r#"("TS3" IN ({fits_sql}))"#)
    );
}

#[test]
fn overprecise_timestamp_literal_against_a_date_addition_is_floored_to_its_precision() {
    let call = || scalar_fn("ADD_HOURS", [col("D"), num_lit(1)]);
    let over = || timestamp_lit("2024-01-01 01:00:00.0000001");
    let fits = || timestamp_lit("2024-01-02 01:00:00");
    // The call renders as it does alone: only the comparison around it changes.
    let call_sql = scan_sql(&call());
    assert_eq!(call_sql, r#"vs_add_hours(CAST("D" AS DATE), 1)"#);
    let floor_sql = scan_sql(&timestamp_lit("2024-01-01 01:00:00"));
    let fits_sql = scan_sql(&fits());
    let never_equal = format!("({call_sql} <> {call_sql})");

    for (shape, filter, expected) in [
        ("=", predicate_equal(call(), over()), never_equal.clone()),
        (
            "= mirrored",
            predicate_equal(over(), call()),
            never_equal.clone(),
        ),
        (
            "= a literal finer than the TIMESTAMP(0) result",
            predicate_equal(call(), timestamp_lit("2024-01-01 01:00:00.123456")),
            never_equal.clone(),
        ),
        (
            ">=",
            compare("predicate_greaterequal", call(), over()),
            format!("({call_sql} > {floor_sql})"),
        ),
        (
            ">= mirrored",
            compare("predicate_greaterequal", over(), call()),
            format!("({call_sql} <= {floor_sql})"),
        ),
        (
            "BETWEEN",
            between(call(), over(), fits()),
            format!("(({call_sql} > {floor_sql}) AND ({call_sql} <= {fits_sql}))"),
        ),
        (
            "IN",
            in_list(call(), [over(), fits()]),
            format!("({never_equal} OR ({call_sql} = {fits_sql}))"),
        ),
        (
            "= a literal that fits",
            predicate_equal(call(), fits()),
            format!("({call_sql} = {fits_sql})"),
        ),
        (
            "= a literal that fits, mirrored",
            predicate_equal(fits(), call()),
            format!("({fits_sql} = {call_sql})"),
        ),
        (
            ">= a literal that fits",
            compare("predicate_greaterequal", call(), fits()),
            format!("({call_sql} >= {fits_sql})"),
        ),
        (
            "BETWEEN literals that fit",
            between(call(), fits(), fits()),
            format!("({call_sql} BETWEEN {fits_sql} AND {fits_sql})"),
        ),
        (
            "IN a literal that fits",
            in_list(call(), [fits()]),
            format!("({call_sql} IN ({fits_sql}))"),
        ),
    ] {
        assert_eq!(scan_sql(&filter), expected, "{shape}");
    }

    // ADD_MINUTES over a DATE is a TIMESTAMP(0); ADD_DAYS and ADD_WEEKS are a DATE, which
    // compares with a nanosecond literal as exact counts.
    let over_sql = scan_sql(&over());
    for (name, floored) in [
        ("ADD_MINUTES", true),
        ("ADD_DAYS", false),
        ("ADD_WEEKS", false),
    ] {
        let call = scalar_fn(name, [col("D"), num_lit(1)]);
        let call_sql = scan_sql(&call);
        let expected = if floored {
            format!("({call_sql} <> {call_sql})")
        } else {
            format!("({} = {})", nanos(&call_sql, 0), nanos(&over_sql, 9))
        };
        assert_eq!(scan_sql(&predicate_equal(call, over())), expected, "{name}");
    }
}

#[test]
fn a_literal_against_a_unified_timestamp_is_floored_to_the_unified_precision() {
    let filter = compare(
        "predicate_greaterequal",
        case_when([col("B")], [col("TS0"), col("TS3")]),
        timestamp_lit("2024-01-01 00:00:00.0005"),
    );
    let union = format!(
        r#"(CASE WHEN "B" THEN {} ELSE {} END)"#,
        narrowed(r#""TS0""#, 3),
        narrowed(r#""TS3""#, 3)
    );
    assert_eq!(
        scan_sql(&filter),
        format!(
            "({union} > {})",
            scan_sql(&timestamp_lit("2024-01-01 00:00:00.000"))
        )
    );
}

#[test]
fn a_constant_count_at_the_limit_renders() {
    let expr = scalar_fn(
        "ADD_MINUTES",
        [col("D"), lit("literal_exactnumeric", "10000000000")],
    );
    assert!(render(&expr).is_ok(), "rendered {:?}", render(&expr));
}

#[test]
fn an_aggregate_takes_exasols_result_type() {
    let wide = || cast_to(ExasolType::decimal(30, 2), col("N"));
    let cases = [
        ("COUNT(*)", count_star(), integer(18)),
        (
            "SUM over DECIMAL(9,2) widens by 11 digits",
            agg_item("SUM", Some("N"), false),
            Inferred::Exact(ExasolType::decimal(20, 2)),
        ),
        (
            "SUM over DECIMAL(30,2) caps at precision 36",
            agg_item_expr("SUM", wide(), false),
            Inferred::Exact(ExasolType::decimal(36, 2)),
        ),
        (
            "SUM over DOUBLE stays DOUBLE",
            agg_item("SUM", Some("F"), false),
            Inferred::Exact(ExasolType::DoublePrecision),
        ),
        (
            "AVG over a DECIMAL is DOUBLE",
            agg_item("AVG", Some("N"), false),
            Inferred::Exact(ExasolType::DoublePrecision),
        ),
        (
            "STDDEV over a DECIMAL is DOUBLE",
            agg_item("STDDEV", Some("N"), false),
            Inferred::Exact(ExasolType::DoublePrecision),
        ),
        (
            "MAX over a CAST takes the CAST's type, not the column's",
            agg_item_expr("MAX", cast_to(ExasolType::decimal(5, 1), col("N")), false),
            Inferred::Exact(ExasolType::decimal(5, 1)),
        ),
    ];
    for (label, aggregate, expected) in cases {
        assert_eq!(type_of(&aggregate), expected, "{label}");
    }
}

/// A guessed type would break the merge of a split aggregate (#476).
#[test]
fn an_aggregate_over_an_argument_without_an_exact_type_has_no_exact_type() {
    let sum = scalar_fn("ADD", [col("N"), num_lit(1)]);
    for name in ["MAX", "SUM"] {
        let aggregate = agg_item_expr(name, sum.clone(), false);
        assert_eq!(type_of(&aggregate).exact(), None, "{name}");
    }
}

/// A `TO_TIMESTAMP` computes at the unit of the digits its values hold, not of its declared
/// `TIMESTAMP(9)`, and keeps 3 digits on Exasol 8.
#[test]
fn to_timestamp_computes_at_the_unit_of_its_digits() {
    use ExasolVersion::{Exasol8, Exasol2025, Unknown};
    let parsed = |format| scalar_fn("TO_TIMESTAMP", [col("S"), str_lit(format)]);
    let fraction = "YYYY-MM-DD HH24:MI:SS.FF6";
    let cases = [
        (
            Exasol2025,
            scalar_fn("ADD_DAYS", [parsed("YYYY-MM-DD"), num_lit(1)]),
            r#"vs_add_days(CAST(vs_to_timestamp(nullif("S", ''), '%Y-%m-%d', 0) AS TIMESTAMP(6)), 1)"#,
        ),
        (
            Exasol2025,
            case_when([col("B")], [parsed("YYYY-MM-DD"), col("D")]),
            r#"(CASE WHEN "B" THEN CAST(vs_to_timestamp(nullif("S", ''), '%Y-%m-%d', 0) AS TIMESTAMP(0)) ELSE CAST("D" AS TIMESTAMP(0)) END)"#,
        ),
        (
            Exasol2025,
            case_when([col("B")], [parsed(fraction), col("TS0")]),
            r#"(CASE WHEN "B" THEN CAST(vs_to_timestamp(nullif("S", ''), '%Y-%m-%d %H:%M:%S%.f', 6) AS TIMESTAMP(6)) ELSE CAST("TS0" AS TIMESTAMP(6)) END)"#,
        ),
        (
            Exasol8,
            parsed(fraction),
            r#"vs_to_timestamp(nullif("S", ''), '%Y-%m-%d %H:%M:%S%.f', 3)"#,
        ),
        (
            Unknown,
            parsed(fraction),
            r#"vs_to_timestamp(nullif("S", ''), '%Y-%m-%d %H:%M:%S%.f', 6)"#,
        ),
    ];
    for (version, expr, sql) in cases {
        let rendered = ScanTyping::new(&columns(), version)
            .render_expression(&ast(&expr))
            .unwrap()
            .sql;
        assert_eq!(rendered, sql, "{expr} on {version:?}");
    }
}

fn render_filter(expr: &Json) -> String {
    ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
        .render_filter(&ast(expr))
        .unwrap()
}

#[test]
fn a_string_column_inside_an_expression_reads_empty_as_null() {
    let cases = [
        (col("S"), r#""S""#),
        (
            scalar_fn("LENGTH", [col("S")]),
            r#"character_length(nullif("S", ''))"#,
        ),
        (agg_item("MIN", Some("S"), false), r#"MIN(nullif("S", ''))"#),
        (
            agg_item("COUNT", Some("S10"), true),
            r#"COUNT(DISTINCT nullif("S10", ''))"#,
        ),
        (
            case_when([predicate_equal(col("S"), str_lit("x"))], [num_lit(1)]),
            r#"(CASE WHEN (nullif("S", '') = 'x') THEN 1 END)"#,
        ),
        (
            scalar_fn("ABS", [col("I")]),
            r#"abs(CAST("I" AS DECIMAL(9,0)))"#,
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(render(&expr).unwrap(), expected, "{expr}");
    }
}

#[test]
fn a_text_function_result_reads_empty_as_null() {
    let cases = [
        (
            scalar_fn("RTRIM", [col("S"), col("S")]),
            r#"nullif(rtrim(nullif("S", ''), nullif("S", '')), '')"#,
        ),
        (
            scalar_fn("LENGTH", [scalar_fn("UPPER", [col("S")])]),
            r#"character_length(upper(nullif("S", '')))"#,
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(render(&expr).unwrap(), expected, "{expr}");
    }
}

#[test]
fn a_filter_over_a_bare_string_column_keeps_the_bare_column() {
    let s = || col("S");
    let x = || str_lit("x");
    let cases = [
        (predicate_equal(s(), x()), r#"("S" = 'x')"#),
        (compare("predicate_greater", s(), x()), r#"("S" > 'x')"#),
        (
            compare("predicate_greaterequal", s(), x()),
            r#"("S" >= 'x')"#,
        ),
        (in_list(s(), [x(), str_lit("y")]), r#"("S" IN ('x', 'y'))"#),
        (
            between(s(), str_lit("a"), str_lit("b")),
            r#"("S" BETWEEN 'a' AND 'b')"#,
        ),
        (
            compare("predicate_notequal", s(), x()),
            r#"(("S" <> 'x') AND ("S" <> ''))"#,
        ),
        (
            compare("predicate_less", s(), x()),
            r#"(("S" < 'x') AND ("S" <> ''))"#,
        ),
        (
            compare("predicate_lessequal", s(), x()),
            r#"(("S" <= 'x') AND ("S" <> ''))"#,
        ),
        (like(s(), "x%"), r#"(("S" LIKE 'x%') AND ("S" <> ''))"#),
        // A literal on the left reads as the mirrored comparison.
        (compare("predicate_less", x(), s()), r#"('x' < "S")"#),
        (
            compare("predicate_greater", x(), s()),
            r#"(('x' > "S") AND ("S" <> ''))"#,
        ),
        (
            and([
                predicate_equal(col("I"), num_lit(1)),
                or([predicate_equal(s(), x()), like(s(), "y")]),
            ]),
            r#"(("I" = 1) AND (("S" = 'x') OR (("S" LIKE 'y') AND ("S" <> ''))))"#,
        ),
        (
            predicate_equal(s(), col("S10")),
            r#"(("S" = "S10") AND ("S" <> ''))"#,
        ),
        (
            compare("predicate_less", s(), col("S10")),
            r#"(nullif("S", '') < nullif("S10", ''))"#,
        ),
        (
            predicate_equal(s(), scalar_fn("UPPER", [col("S10")])),
            r#"(nullif("S", '') = upper(nullif("S10", '')))"#,
        ),
        (
            not(predicate_equal(s(), x())),
            r#"(NOT (nullif("S", '') = 'x'))"#,
        ),
        (
            not(in_list(s(), [x()])),
            r#"(NOT (nullif("S", '') IN ('x')))"#,
        ),
    ];
    for (filter, expected) in cases {
        assert_eq!(render_filter(&filter), expected, "{filter}");
    }
    // Outside a filter a FALSE result differs from a NULL one.
    assert_eq!(
        render(&predicate_equal(s(), x())).unwrap(),
        r#"(nullif("S", '') = 'x')"#
    );
}

#[test]
fn a_null_test_over_a_bare_string_column_holds_for_an_empty_string() {
    let cases = [
        (is_null(col("S")), r#"(("S" IS NULL) OR ("S" = ''))"#),
        (
            is_not_null(col("S")),
            r#"(("S" IS NOT NULL) AND ("S" <> ''))"#,
        ),
        (
            not(is_not_null(col("S"))),
            r#"(NOT (("S" IS NOT NULL) AND ("S" <> '')))"#,
        ),
        (is_null(col("I")), r#"("I" IS NULL)"#),
        (
            is_null(scalar_fn("LTRIM", [col("S")])),
            r#"(nullif(ltrim(nullif("S", '')), '') IS NULL)"#,
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(render_filter(&expr), expected, "{expr}");
        assert_eq!(render(&expr).unwrap(), expected, "{expr}");
    }
}

#[test]
fn replace_reads_a_null_search_as_no_match_and_a_null_replacement_as_empty() {
    assert_eq!(
        render(&scalar_fn("REPLACE", [col("S"), col("S10"), null_lit()])).unwrap(),
        r#"nullif(CASE WHEN nullif("S10", '') IS NULL THEN nullif("S", '') ELSE replace(nullif("S", ''), nullif("S10", ''), coalesce(NULL, '')) END, '')"#
    );
}

#[test]
fn a_string_column_operand_reads_empty_as_null() {
    let cases = [
        (col("S10"), r#"nullif("S10", '')"#),
        (col("I"), r#""I""#),
        (
            scalar_fn("LENGTH", [col("S")]),
            r#"character_length(nullif("S", ''))"#,
        ),
    ];
    for (expr, expected) in cases {
        let operand =
            ScanTyping::new(&columns(), ExasolVersion::Exasol2025).render_operand(&ast(&expr));
        assert_eq!(operand.unwrap().sql, expected, "{expr}");
    }
}

/// Exasol rounds a length, count, start, or code to an integer; DataFusion takes only `Int64`.
#[test]
fn string_function_numeric_arguments_convert_to_int64() {
    let length = |sql: &str| format!("(CASE WHEN {sql} >= 0 THEN {sql} END)");
    let s = r#"nullif("S", '')"#;
    let cases = [
        (
            "integer literal",
            scalar_fn("RPAD", [col("S"), num_lit(3)]),
            format!("rpad({s}, 3)"),
        ),
        (
            "integer arithmetic",
            scalar_fn("RPAD", [col("S"), scalar_fn("ADD", [col("I"), num_lit(1)])]),
            format!(
                "rpad({s}, {})",
                length(r#"CAST((CAST("I" AS DECIMAL(9,0)) + 1) AS BIGINT)"#)
            ),
        ),
        (
            "DECIMAL(9,2)",
            scalar_fn("LEFT", [col("S"), col("N")]),
            format!("left({s}, {})", length(r#"CAST(round("N") AS BIGINT)"#)),
        ),
        (
            "negative literal",
            scalar_fn("RIGHT", [col("S"), num_lit(-1)]),
            format!("right({s}, {})", length("CAST(-1 AS BIGINT)")),
        ),
        (
            "DOUBLE start, integer length",
            scalar_fn("SUBSTR", [col("S"), col("F"), col("I")]),
            format!(
                concat!(
                    r#"substr(nullif("S", ''), CAST(CASE WHEN CAST(round(CASE WHEN isnan("F") THEN NULL ELSE "F" END) AS BIGINT) > 0 "#,
                    r#"THEN CAST(round(CASE WHEN isnan("F") THEN NULL ELSE "F" END) AS BIGINT) WHEN CAST(round(CASE WHEN isnan("F") THEN NULL ELSE "F" END) AS BIGINT) = 0 THEN 1 "#,
                    r#"WHEN character_length(nullif("S", '')) + CAST(round(CASE WHEN isnan("F") THEN NULL ELSE "F" END) AS BIGINT) >= 0 "#,
                    r#"THEN character_length(nullif("S", '')) + CAST(round(CASE WHEN isnan("F") THEN NULL ELSE "F" END) AS BIGINT) + 1 "#,
                    r#"END AS BIGINT), {})"#
                ),
                length(r#"CAST("I" AS BIGINT)"#)
            ),
        ),
        (
            "REPEAT count",
            scalar_fn("REPEAT", [col("S"), col("I18")]),
            format!(r#"repeat({s}, CAST("I18" AS BIGINT))"#),
        ),
        (
            "fractional literal",
            scalar_fn("CHR", [num_lit("65.5")]),
            "chr(CAST(round(65.5) AS BIGINT))".to_owned(),
        ),
    ];
    for (label, expr, sql) in cases {
        assert_eq!(
            render(&expr).unwrap(),
            format!("nullif({sql}, '')"),
            "{label}"
        );
    }
    assert!(render(&scalar_fn("LPAD", [col("S"), col("UNKNOWN")])).is_err());
}

/// The scan reads a stored NaN of `F` as NULL.
const F_AS_NULL: &str = r#"CASE WHEN isnan("F") THEN NULL ELSE "F" END"#;

#[test]
fn a_double_column_inside_an_expression_reads_nan_as_null() {
    let cases = [
        (col("F"), r#""F""#.to_string()),
        (
            case_when([predicate_equal(col("F"), num_lit(1))], [num_lit(1)]),
            format!("(CASE WHEN ({F_AS_NULL} = 1) THEN 1 END)"),
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(render(&expr).unwrap(), expected, "{expr}");
    }
    let operand = ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
        .render_operand(&ast(&col("F")))
        .unwrap();
    assert_eq!(operand.sql, F_AS_NULL);
}

/// Scenario: MOD translates to the modulo operator
/// Scenario: Arithmetic operators translate to binary SQL expressions
#[test]
fn a_numeric_function_that_can_compute_in_floating_point_is_checked_finite() {
    let cases = [
        (
            scalar_fn("LN", [col("F")]),
            format!("{CHECKED_FINITE_FN}(ln(CAST({F_AS_NULL} AS DOUBLE)), 'LN')"),
        ),
        (
            scalar_fn("LN", [col("N")]),
            format!(r#"{CHECKED_FINITE_FN}(ln("N"), 'LN')"#),
        ),
        (
            scalar_fn("MULT", [col("F"), num_lit(2)]),
            format!("{CHECKED_FINITE_FN}((CAST({F_AS_NULL} AS DOUBLE) * 2), 'MULT')"),
        ),
        (
            scalar_fn("MOD", [col("F"), col("G")]),
            format!(
                r#"{CHECKED_FINITE_FN}((CAST({F_AS_NULL} AS DOUBLE) % CAST(CASE WHEN isnan("G") THEN NULL ELSE "G" END AS DOUBLE)), 'MOD')"#
            ),
        ),
        // Exact arithmetic cannot leave the finite range, and FLOAT_DIV checks itself.
        (
            scalar_fn("MULT", [col("N"), col("I")]),
            r#"("N" * CAST("I" AS DECIMAL(9,0)))"#.to_string(),
        ),
        (
            scalar_fn("FLOAT_DIV", [col("I"), col("I")]),
            r#"vs_checked_float_div(CAST("I" AS DECIMAL(9,0)), CAST("I" AS DECIMAL(9,0)))"#
                .to_string(),
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(render(&expr).unwrap(), expected, "{expr}");
    }
}

/// A NaN row passes in a row group whose statistics, which leave NaN out, prove every row
/// matches, so every comparison is guarded. The E2E suite covers each operator; these are the
/// forms it does not reach.
#[test]
fn a_filter_over_a_bare_double_column_keeps_the_bare_column() {
    let f = || col("F");
    let one = || num_lit(1);
    let cases = [
        (
            compare("predicate_lessequal", f(), one()),
            r#"(("F" <= 1) AND (NOT isnan("F")))"#.to_string(),
        ),
        // A literal on the left reads as the mirrored comparison.
        (
            compare("predicate_greater", one(), f()),
            r#"((1 > "F") AND (NOT isnan("F")))"#.to_string(),
        ),
    ];
    for (filter, expected) in cases {
        assert_eq!(render_filter(&filter), expected, "{filter}");
    }
    // Outside a filter a FALSE result differs from a NULL one.
    assert_eq!(
        render(&compare("predicate_greater", f(), one())).unwrap(),
        format!("({F_AS_NULL} > 1)")
    );
    assert_eq!(
        render(&is_null(f())).unwrap(),
        r#"(("F" IS NULL) OR isnan("F"))"#
    );
}

fn half() -> Json {
    lit("literal_exactnumeric", "0.5")
}

#[test]
fn a_day_count_added_to_a_date_renders_as_add_days() {
    let ts = r#"CAST("TS" AS TIMESTAMP(6))"#;
    let d = r#"CAST("D" AS DATE)"#;
    let flag = r#"(CASE "B" WHEN TRUE THEN 1 WHEN FALSE THEN 0 END)"#;
    for (name, arguments, expected) in [
        ("ADD", [col("TS"), num_lit(1)], format!("{ts}, 1")),
        ("ADD", [num_lit(1), col("TS")], format!("{ts}, 1")),
        ("SUB", [col("TS"), num_lit(1)], format!("{ts}, (0 - (1))")),
        ("SUB", [col("TS"), num_lit(-1)], format!("{ts}, (0 - (-1))")),
        (
            "ADD",
            [col("D"), col("I")],
            format!(r#"{d}, CAST("I" AS DECIMAL(9,0))"#),
        ),
        ("ADD", [col("D"), half()], format!("{d}, 0.5")),
        ("SUB", [col("D"), col("N")], format!(r#"{d}, (0 - ("N"))"#)),
        ("ADD", [col("TS"), col("B")], format!("{ts}, {flag}")),
        ("ADD", [col("TS"), null_lit()], format!("{ts}, NULL")),
        ("ADD", [col("D"), null_lit()], format!("{d}, NULL")),
        ("ADD", [col("B"), col("D")], format!("{d}, {flag}")),
        ("SUB", [col("D"), col("B")], format!("{d}, (0 - ({flag}))")),
        (
            "ADD",
            [col("D"), scalar_fn("SUB", [col("D"), col("D")])],
            format!(r#"{d}, CAST(("D" - "D") AS DECIMAL(9,0))"#),
        ),
    ] {
        assert_eq!(
            render(&scalar_fn(name, arguments)).unwrap(),
            format!("vs_add_days({expected})")
        );
    }
}

#[test]
fn a_date_plus_a_day_count_keeps_the_type_of_the_date() {
    for expr in [
        scalar_fn("ADD", [col("D"), num_lit(1)]),
        scalar_fn("ADD", [num_lit(1), col("D")]),
        scalar_fn("SUB", [col("D"), col("B")]),
        scalar_fn("ADD", [col("D"), null_lit()]),
    ] {
        assert_eq!(inferred(&expr), DATE, "{expr}");
    }
    let shifted = scalar_fn("SUB", [col("TS"), num_lit(1)]);
    assert_eq!(inferred(&shifted), inferred(&col("TS")));
    assert!(inferred(&scalar_fn("SUB", [col("D"), col("D")])).is_integer());
}

#[test]
fn plus_and_minus_over_numbers_and_two_dates_stay_infix() {
    for (name, arguments, expected) in [
        (
            "ADD",
            [col("I"), num_lit(1)],
            r#"(CAST("I" AS DECIMAL(9,0)) + 1)"#,
        ),
        ("SUB", [col("D"), col("D")], r#"("D" - "D")"#),
    ] {
        assert_eq!(render(&scalar_fn(name, arguments)).unwrap(), expected);
    }
}

#[test]
fn plus_and_minus_the_scan_cannot_match_decline() {
    for (name, arguments) in [
        ("SUB", [col("TS"), col("TS")]),
        ("SUB", [col("TS"), col("D")]),
        ("SUB", [num_lit(1), col("D")]),
        ("ADD", [col("D"), col("D")]),
        ("ADD", [col("D"), col("S")]),
        ("ADD", [col("D"), col("UNKNOWN")]),
        ("ADD", [col("LTZ"), num_lit(1)]),
        ("ADD", [col("TS"), half()]),
        ("ADD", [half(), col("TS")]),
        ("SUB", [col("TS"), half()]),
        ("ADD", [col("TS"), col("F")]),
        ("ADD", [col("TS"), scalar_fn("ADD", [col("I"), half()])]),
        (
            "ADD",
            [col("D"), lit("literal_exactnumeric", "10000000001")],
        ),
        (
            "ADD",
            [lit("literal_exactnumeric", "10000000001"), col("D")],
        ),
        ("ADD", [col("B"), num_lit(1)]),
        ("SUB", [num_lit(5), col("B")]),
        ("ADD", [col("B"), col("UNKNOWN")]),
        ("ADD", [col("UNKNOWN"), num_lit(1)]),
    ] {
        let expr = scalar_fn(name, arguments);
        assert!(render(&expr).is_err(), "{expr} must decline");
    }
}

fn micro_literal(value: &str) -> String {
    format!("arrow_cast('{value}', 'Timestamp(Microsecond, None)')")
}

fn nano_literal(value: &str) -> String {
    format!("arrow_cast('{value}', 'Timestamp(Nanosecond, None)')")
}

/// The exact DECIMAL nanosecond count of `sql`, a value whose values hold `digits` digits.
fn nanos(sql: &str, digits: u8) -> String {
    let unit = TimestampUnit::holding(digits).digits();
    let count = count(&narrowed(sql, unit));
    match 9 - unit {
        0 => count,
        scale => format!("({count} * {})", 10u64.pow(scale.into())),
    }
}

fn render_with(
    columns: &TypedColumns,
    version: ExasolVersion,
    expr: &Json,
) -> Result<String, UdfError> {
    ScanTyping::new(columns, version)
        .render_expression(&ast(expr))
        .map(|fragment| fragment.sql)
}

/// Scenario: Operands without nanoseconds meet at the finer unit
/// Scenario: A nanosecond operand compares with a coarser operand as exact counts
/// Scenario: A branch form that mixes nanoseconds with a coarser value runs in Exasol
/// Scenario: Literal nodes translate to SQL literal forms
#[test]
fn the_unit_rule_places_every_meeting() {
    let far = "9999-12-31 00:00:00";
    let near = "2024-01-01 00:00:00";
    let nano = "2024-01-01 00:00:00.000000001";
    let ts9 = nanos(r#""TS9""#, 9);
    let ts6 = nanos(r#""TS""#, 6);
    let d = nanos(r#""D""#, 0);
    let far_count = nanos(&micro_literal(far), 0);
    let cases = [
        (
            compare("predicate_less", col("TS0"), col("TS")),
            r#"(CAST("TS0" AS TIMESTAMP(6)) < "TS")"#.to_string(),
        ),
        (
            compare("predicate_greaterequal", col("D"), col("TS3")),
            r#"(CAST("D" AS TIMESTAMP(3)) >= "TS3")"#.to_string(),
        ),
        (
            compare("predicate_greater", col("TS"), col("D")),
            r#"("TS" > CAST("D" AS TIMESTAMP(6)))"#.to_string(),
        ),
        (
            compare("predicate_less", col("D"), timestamp_lit(near)),
            format!(r#"(CAST("D" AS TIMESTAMP(0)) < {})"#, micro_literal(near)),
        ),
        (
            compare("predicate_less", col("TS9"), col("TS")),
            format!("({ts9} < {ts6})"),
        ),
        (predicate_equal(col("D"), col("TS9")), format!("({d} = {ts9})")),
        (
            compare("predicate_greater", col("TS9"), timestamp_lit(far)),
            format!("({ts9} > {far_count})"),
        ),
        (
            compare("predicate_less", timestamp_lit(far), col("TS9")),
            format!("({far_count} < {ts9})"),
        ),
        (
            compare("predicate_greater", col("TS9"), timestamp_lit(near)),
            format!(r#"("TS9" > {})"#, nano_literal(near)),
        ),
        (
            predicate_equal(col("D"), timestamp_lit(nano)),
            format!("({d} = {})", nanos(&nano_literal(nano), 9)),
        ),
        (
            between(col("TS9"), col("D"), col("TS")),
            format!("(({ts9} >= {d}) AND ({ts9} <= {ts6}))"),
        ),
        (
            in_list(col("TS9"), [col("TS"), null_lit()]),
            format!(r#"(({ts9} = {ts6}) OR ("TS9" = NULL))"#),
        ),
        (
            in_list(col("TS"), [date_lit("9999-12-31"), col("TS0")]),
            r#"(("TS" = CAST(DATE '9999-12-31' AS TIMESTAMP(6))) OR ("TS" = CAST("TS0" AS TIMESTAMP(6))))"#.to_string(),
        ),
        (
            nullif(col("D"), col("TS")),
            r#"(CASE WHEN (CAST("D" AS TIMESTAMP(6)) = "TS") THEN NULL ELSE "D" END)"#.to_string(),
        ),
        (
            predicate_equal(col("D"), date_lit("9999-12-31")),
            r#"("D" = DATE '9999-12-31')"#.to_string(),
        ),
        (
            predicate_equal(col("D"), col("LTZ")),
            r#"("D" = "LTZ")"#.to_string(),
        ),
        (
            between(col("D"), col("TS0"), col("TS3")),
            r#"((CAST("D" AS TIMESTAMP(0)) >= "TS0") AND (CAST("D" AS TIMESTAMP(3)) <= "TS3"))"#.to_string(),
        ),
        (
            case_of(col("TS9"), [col("TS")], [num_lit(1), num_lit(0)]),
            format!("(CASE WHEN ({ts9} = {ts6}) THEN 1 ELSE 0 END)"),
        ),
        (
            nullif(col("TS9"), col("TS")),
            format!(r#"(CASE WHEN ({ts9} = {ts6}) THEN NULL ELSE CAST("TS9" AS TIMESTAMP(9)) END)"#),
        ),
        (
            case_when([col("B")], [col("TS9"), timestamp_lit("2024-01-01 00:00:00.123456789")]),
            format!(
                r#"(CASE WHEN "B" THEN CAST("TS9" AS TIMESTAMP(9)) ELSE CAST({} AS TIMESTAMP(9)) END)"#,
                nano_literal("2024-01-01 00:00:00.123456789")
            ),
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(scan_sql(&expr), expected, "{expr}");
    }
    let ns = |sql: &str| format!("CAST({sql} AS TIMESTAMP(9))");
    let in_range = [
        (
            scalar_fn("GREATEST", [date_lit("2020-01-01"), col("TS9")]),
            format!(
                r#"greatest({}, {})"#,
                ns(&nano_literal("2020-01-01 00:00:00")),
                ns(r#""TS9""#)
            ),
        ),
        (
            case_when([col("B")], [col("TS9"), timestamp_lit(near)]),
            format!(
                r#"(CASE WHEN "B" THEN {} ELSE {} END)"#,
                ns(r#""TS9""#),
                ns(&nano_literal(near))
            ),
        ),
    ];
    for (expr, expected) in in_range {
        let sql = scan_sql(&expr);
        assert!(sql.contains(&expected), "{expr}: {sql}");
    }
    for branches in [
        case_when([col("B")], [col("TS"), col("TS9")]),
        case_when([col("B")], [col("TS9"), col("D")]),
        scalar_fn("GREATEST", [col("TS"), col("TS9")]),
        scalar_fn("LEAST", [col("D"), col("TS9")]),
        case_when(
            [col("B")],
            [col("TS9"), timestamp_lit("9999-12-31 00:00:00.500000001")],
        ),
        scalar_fn("GREATEST", [col("TS9"), timestamp_lit(far)]),
        scalar_fn("LEAST", [col("TS9"), date_lit("9999-12-31")]),
        scalar_fn("LEAST", [col("TS9"), date_lit("1677-09-21")]),
    ] {
        assert!(render(&branches).is_err(), "{branches} must decline");
    }
}

/// Scenario: An expression the rule cannot place runs in Exasol
#[test]
fn forms_the_unit_rule_cannot_place_decline() {
    let out_of_range = || timestamp_lit("9999-12-31 00:00:00.500000001");
    let parsed = scalar_fn(
        "TO_TIMESTAMP",
        [col("S"), str_lit("YYYY-MM-DD HH24:MI:SS.FF6")],
    );
    for (version, expr) in [
        (
            ExasolVersion::Unknown,
            compare("predicate_less", parsed.clone(), col("D")),
        ),
        (
            ExasolVersion::Unknown,
            compare(
                "predicate_less",
                col("TS"),
                timestamp_lit("2024-01-01 00:00:00.5"),
            ),
        ),
        (
            ExasolVersion::Exasol2025,
            compare("predicate_less", col("TS9"), out_of_range()),
        ),
        (
            ExasolVersion::Exasol2025,
            predicate_equal(col("D"), out_of_range()),
        ),
    ] {
        assert!(
            render_with(&columns(), version, &expr).is_err(),
            "{expr} on {version:?} must decline"
        );
    }
    // A column with fewer digits floors the literal, so the comparison stays in the scan.
    assert_eq!(
        scan_sql(&compare("predicate_less", col("TS"), out_of_range())),
        format!(
            r#"("TS" <= {})"#,
            micro_literal("9999-12-31 00:00:00.500000")
        )
    );
    assert_eq!(
        render_with(
            &columns(),
            ExasolVersion::Unknown,
            &compare(
                "predicate_less",
                col("TS0"),
                timestamp_lit("2024-01-01 00:00:00.5")
            ),
        )
        .unwrap(),
        format!(r#"("TS0" <= {})"#, micro_literal("2024-01-01 00:00:00"))
    );
}

/// Scenario: A comparison reads each column's unit from its source type
#[test]
fn a_comparison_reads_each_columns_unit_from_its_source_type() {
    let columns = typed_columns(&[
        ("D", ExasolType::Date),
        ("TSN", ExasolType::timestamp(3)),
        ("TSU", ExasolType::timestamp(3)),
        ("B", ExasolType::Boolean),
    ])
    .with_source_digits("TSN", 9)
    .with_source_digits("TSU", 6);
    let render = |expr: Json| render_with(&columns, ExasolVersion::Exasol8, &expr).unwrap();
    let tsn = nanos(r#""TSN""#, 9);
    assert_eq!(
        render(compare("predicate_less", col("TSN"), col("D"))),
        format!("({tsn} < {})", nanos(r#""D""#, 0))
    );
    assert_eq!(
        render(predicate_equal(col("TSN"), col("TSU"))),
        format!("({tsn} = {})", nanos(r#""TSU""#, 6))
    );
    // A branch form narrows to the declared precision, so it stays in the scan.
    assert_eq!(
        render(case_when([col("B")], [col("TSN"), col("D")])),
        r#"(CASE WHEN "B" THEN CAST("TSN" AS TIMESTAMP(3)) ELSE CAST("D" AS TIMESTAMP(3)) END)"#
    );
    assert!(
        render(scalar_fn("SECONDS_BETWEEN", [col("TSN"), col("TSU")]))
            .contains(r#"CAST("TSN" AS TIMESTAMP(3))"#)
    );
}

/// Scenario: CAST to TIMESTAMP renders the declared fractional-seconds precision per SQL dialect
/// Scenario: A CAST to more fractional digits changes only the declared type
#[test]
fn a_widening_cast_changes_only_the_type() {
    let cast = |precision: u8, source: &str| cast_to(ExasolType::timestamp(precision), col(source));
    for (expr, sql, ty) in [
        (cast(9, "TS"), r#"CAST("TS" AS TIMESTAMP(6))"#, coarse(9, 6)),
        (cast(9, "D"), r#"CAST("D" AS TIMESTAMP(0))"#, coarse(9, 0)),
        (
            cast(6, "TS0"),
            r#"CAST("TS0" AS TIMESTAMP(0))"#,
            coarse(6, 0),
        ),
        (cast(3, "TS"), r#"CAST("TS" AS TIMESTAMP(3))"#, timestamp(3)),
        (
            cast(9, "TS9"),
            r#"CAST("TS9" AS TIMESTAMP(9))"#,
            timestamp(9),
        ),
    ] {
        assert_eq!(scan_sql(&expr), sql, "{expr}");
        assert_eq!(type_of(&expr), ty, "{expr}");
    }
    assert!(
        render(&cast(7, "TS")).is_err(),
        "TIMESTAMP(7) keeps declining"
    );
    assert_eq!(
        scan_sql(&predicate_equal(cast(9, "TS"), col("TS9"))),
        format!(
            "({} = {})",
            nanos(r#"CAST("TS" AS TIMESTAMP(6))"#, 6),
            nanos(r#""TS9""#, 9)
        )
    );
}

/// Scenario: A time difference counts each argument in its own unit
#[test]
fn time_between_over_a_literal_outside_the_nanosecond_range_declines() {
    let far = || timestamp_lit("9999-12-31 00:00:00.500000001");
    assert!(render(&scalar_fn("SECONDS_BETWEEN", [col("TS"), far()])).is_err());
    assert!(render(&scalar_fn("HOURS_BETWEEN", [far(), col("D")])).is_err());
    assert!(
        render(&scalar_fn(
            "SECONDS_BETWEEN",
            [col("TS"), timestamp_lit("9999-12-31 00:00:00.5")]
        ))
        .is_ok()
    );
}

/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
#[test]
fn date_trunc_over_nanoseconds_meets_a_nanosecond_operand_by_the_unit_rule() {
    let micro = r#"arrow_cast("TS9", 'Timestamp(Microsecond, None)')"#;
    let floored = format!(
        r#"(CASE WHEN ((CAST("TS9" AS BIGINT) % 1000) < 0) THEN ({micro} - INTERVAL '1 microsecond') ELSE {micro} END)"#
    );
    let day = scalar_fn("DATE_TRUNC", [str_lit("day"), col("TS9")]);
    assert_eq!(scan_sql(&day), format!("date_trunc('day', {floored})"));
    assert_eq!(type_of(&day), coarse(9, 6));
    let month = scan_sql(&scalar_fn("DATE_TRUNC", [str_lit("month"), col("TS9")]));
    assert_eq!(month, r#"vs_date_trunc('month', "TS9")"#);
    assert_eq!(
        scan_sql(&predicate_equal(day.clone(), col("TS9"))),
        format!(
            "({} = {})",
            nanos(&format!("date_trunc('day', {floored})"), 6),
            nanos(r#""TS9""#, 9)
        )
    );
}

/// Scenario: An expression the rule cannot place runs in Exasol
#[test]
fn a_nanosecond_literal_outside_the_range_declines_wherever_it_is_not_floored() {
    let far = || timestamp_lit("2300-01-01 00:00:00.000000001");
    assert!(render(&far()).is_err(), "a bare select item");
    assert!(render(&scalar_fn("ADD_DAYS", [far(), col("I")])).is_err());
    assert!(
        render(&compare("predicate_less", col("TS"), far())).is_ok(),
        "a column of fewer digits floors it"
    );
    assert!(render(&timestamp_lit("2300-01-01 00:00:00.5")).is_ok());
}

/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
#[test]
fn a_calendar_date_trunc_over_another_one_writes_its_source_once() {
    let trunc = |unit: &str, source: Json| scalar_fn("DATE_TRUNC", [str_lit(unit), source]);
    for source in ["TS", "TS9", "D"] {
        let once = render(&trunc("month", col(source))).unwrap();
        let nested = render(&trunc("year", trunc("month", col(source)))).unwrap();
        assert_eq!(nested, format!("vs_date_trunc('year', {once})"));
        let twice = trunc("quarter", trunc("quarter", trunc("year", col(source))));
        assert!(render(&twice).is_ok(), "{twice}");
    }
}

/// Scenario: A nanosecond operand compares with a coarser operand as exact counts
#[test]
fn every_operator_compares_a_nanosecond_column_with_a_coarser_operand_as_counts() {
    let far = "9999-12-31 00:00:00";
    let coarser = [
        (col("TS"), nanos(r#""TS""#, 6)),
        (col("D"), nanos(r#""D""#, 0)),
        (timestamp_lit(far), nanos(&micro_literal(far), 0)),
    ];
    for (kind, op) in [
        ("predicate_equal", "="),
        ("predicate_notequal", "<>"),
        ("predicate_less", "<"),
        ("predicate_lessequal", "<="),
        ("predicate_greater", ">"),
        ("predicate_greaterequal", ">="),
    ] {
        for (operand, count) in &coarser {
            let expr = compare(kind, col("TS9"), operand.clone());
            assert_eq!(
                scan_sql(&expr),
                format!("({} {op} {count})", nanos(r#""TS9""#, 9)),
                "{expr}"
            );
        }
    }
}

/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
#[test]
fn date_trunc_floors_a_nanosecond_source_that_exasol_8_declares_in_milliseconds() {
    let columns = typed_columns(&[("TSN", ExasolType::timestamp(3))]).with_source_digits("TSN", 9);
    let floor = scan_sql::microsecond_floor(r#""TSN""#);
    for (unit, expected) in [
        ("day", format!("date_trunc('day', {floor})")),
        ("year", r#"vs_date_trunc('year', "TSN")"#.to_string()),
    ] {
        let expr = scalar_fn("DATE_TRUNC", [str_lit(unit), col("TSN")]);
        assert_eq!(
            render_with(&columns, ExasolVersion::Exasol8, &expr).unwrap(),
            expected,
            "{unit}"
        );
    }
}

/// Scenario: A result with more than 6 fractional digits runs in Exasol
/// Scenario: The scan reads a TO_TIMESTAMP string as Exasol does
#[test]
fn a_date_result_with_more_than_6_digits_runs_in_exasol() {
    let ff9 = || str_lit("YYYY-MM-DD HH24:MI:SS.FF9");
    let nanosecond = [
        scalar_fn("ADD_DAYS", [col("TS9"), num_lit(1)]),
        scalar_fn("ADD_HOURS", [col("TS7"), col("I")]),
        scalar_fn(
            "ADD_WEEKS",
            [timestamp_lit("2024-01-01 00:00:00.000000001"), col("I")],
        ),
        scalar_fn("TO_TIMESTAMP", [col("S"), ff9()]),
        scalar_fn("ADD", [col("TS9"), num_lit(1)]),
        scalar_fn("SUB", [col("TS9"), num_lit(1)]),
    ];
    for expr in nanosecond {
        assert!(render(&expr).is_err(), "{expr} must run in Exasol");
    }
    // An unknown version takes the digits from the format's FF9.
    let unknown = ScanTyping::new(&columns(), ExasolVersion::Unknown)
        .render_expression(&ast(&scalar_fn("TO_TIMESTAMP", [col("S"), ff9()])));
    assert!(unknown.is_err());
    // Exasol 8 declares TIMESTAMP(3), so a nanosecond source computes in microseconds.
    let exasol8 = typed_columns(&[("TSN", ExasolType::timestamp(3))]).with_source_digits("TSN", 9);
    assert_eq!(
        render_with(
            &exasol8,
            ExasolVersion::Exasol8,
            &scalar_fn("ADD_DAYS", [col("TSN"), num_lit(1)])
        )
        .unwrap(),
        r#"vs_add_days(CAST("TSN" AS TIMESTAMP(6)), 1)"#
    );
    // At most 6 digits the scan's microseconds span Exasol's whole range.
    for expr in [
        scalar_fn("ADD_DAYS", [col("TS"), num_lit(1)]),
        scalar_fn("ADD_MINUTES", [col("D"), col("I")]),
        scalar_fn(
            "TO_TIMESTAMP",
            [col("S"), str_lit("YYYY-MM-DD HH24:MI:SS.FF6")],
        ),
    ] {
        assert!(render(&expr).is_ok(), "{expr}");
    }
}

/// Scenario: A comparison over a result with more than 6 fractional digits runs in the scan
#[test]
fn a_comparison_takes_a_nanosecond_date_result_as_its_count() {
    let far = "9999-12-31 00:00:00";
    let near = "2024-01-01 00:00:00.000000001";
    let add_days = || scalar_fn("ADD_DAYS", [col("TS9"), num_lit(1)]);
    let add_days_count = r#"vs_add_days_ns_count(CAST("TS9" AS TIMESTAMP(9)), 1)"#;
    let parse = || {
        scalar_fn(
            "TO_TIMESTAMP",
            [col("S"), str_lit("YYYY-MM-DD HH24:MI:SS.FF9")],
        )
    };
    let cases = [
        (
            compare("predicate_greater", add_days(), timestamp_lit(far)),
            format!("({add_days_count} > {})", nanos(&micro_literal(far), 0)),
        ),
        (
            compare("predicate_less", col("D"), add_days()),
            format!(r#"({} < {add_days_count})"#, nanos(r#""D""#, 0)),
        ),
        (
            compare("predicate_equal", add_days(), col("TS9")),
            format!("({add_days_count} = {})", nanos(r#""TS9""#, 9)),
        ),
        (
            between(parse(), col("TS"), timestamp_lit(near)),
            format!(
                r#"((vs_to_timestamp_ns_count(nullif("S", ''), '%Y-%m-%d %H:%M:%S%.f', 9) >= {}) AND (vs_to_timestamp_ns_count(nullif("S", ''), '%Y-%m-%d %H:%M:%S%.f', 9) <= {}))"#,
                nanos(r#""TS""#, 6),
                nanos(&nano_literal(near), 9)
            ),
        ),
        (
            in_list(
                scalar_fn("SUB", [col("TS9"), num_lit(1)]),
                [col("TS9"), null_lit()],
            ),
            format!(
                r#"((vs_add_days_ns_count(CAST("TS9" AS TIMESTAMP(9)), (0 - (1))) = {}) OR (vs_add_days_ns_count(CAST("TS9" AS TIMESTAMP(9)), (0 - (1))) = NULL))"#,
                nanos(r#""TS9""#, 9)
            ),
        ),
    ];
    for (expr, expected) in cases {
        assert_eq!(scan_sql(&expr), expected, "{expr}");
    }
    // Only a comparison takes the count: the value itself, or one nested deeper, runs in Exasol.
    for expr in [
        add_days(),
        compare(
            "predicate_greater",
            scalar_fn("ADD_DAYS", [add_days(), num_lit(1)]),
            col("TS9"),
        ),
        compare(
            "predicate_greater",
            add_days(),
            timestamp_lit("9999-12-31 00:00:00.500000001"),
        ),
    ] {
        assert!(render(&expr).is_err(), "{expr} must run in Exasol");
    }
    let unknown = ScanTyping::new(&columns(), ExasolVersion::Unknown)
        .render_expression(&ast(&compare("predicate_greater", parse(), col("TS"))));
    assert!(unknown.is_err(), "an unknown version proves no digits");
}

/// Scenario: A scalar call over argument types its function does not take runs in Exasol
#[test]
fn a_call_that_matches_no_overload_declines() {
    for expr in [
        scalar_fn("ABS", [col("B")]),
        scalar_fn("SQRT", [col("D")]),
        scalar_fn("EXP", [col("D")]),
        scalar_fn("TRUNC", [col("D")]),
        scalar_fn("MOD", [col("TS"), num_lit(2)]),
        scalar_fn("DIV", [col("N"), num_lit(2)]),
        scalar_fn("DATE_TRUNC", [str_lit("day"), col("I")]),
        scalar_fn("ADD_DAYS", [col("I"), num_lit(1)]),
        scalar_fn("ABS", [col("UNKNOWN")]),
        scalar_fn("MULT", [col("UNKNOWN"), num_lit(2)]),
    ] {
        let err = render(&expr).unwrap_err().to_string();
        assert!(
            err.contains("takes no arguments of these types in the scan"),
            "{expr}: {err}"
        );
        assert_eq!(inferred(&expr), Inferred::Unknown, "{expr}");
    }
    // A call that matches an overload Exasol computes keeps that overload's type.
    let in_exasol = scalar_fn("TO_TIMESTAMP", [col("D")]);
    let err = render(&in_exasol).unwrap_err().to_string();
    assert!(!err.contains("takes no arguments"), "{err}");
    assert!(
        inferred(&in_exasol).is_timestamp(),
        "{:?}",
        inferred(&in_exasol)
    );
}

/// How the scan computes a division, if it does.
#[derive(Debug, PartialEq)]
enum Division {
    /// `vs_checked_float_div`, typed DOUBLE where Float64 holds both operands.
    Float {
        double: bool,
    },
    /// The exact product of the dividend and the divisor's reciprocal, rendered as this text.
    Exact(&'static str),
    InExasol,
}

fn division(expr: &Json) -> Division {
    match render(expr) {
        Err(_) => Division::InExasol,
        Ok(sql) if sql.starts_with(crate::CHECKED_FLOAT_DIV_FN) => Division::Float {
            double: type_of(expr) == DOUBLE,
        },
        Ok(sql) => {
            assert_eq!(type_of(expr), Inferred::Kind(Kind::Number), "{sql}");
            let reciprocal = sql.rsplit(" * ").next().unwrap().strip_suffix(')').unwrap();
            Division::Exact(reciprocal.to_string().leak())
        }
    }
}

/// Scenario: FLOAT_DIV renders true float division in the DataFusion dialect
/// Scenario: A division by a literal of only factors 2 and 5 multiplies by its exact reciprocal
#[test]
fn a_division_runs_in_the_scan_as_float_or_exact_division() {
    use Division::{Exact, Float, InExasol};
    let div = |left: Json, right: Json| scalar_fn("FLOAT_DIV", [left, right]);
    let difference = scalar_fn("SUB", [col("I"), col("I")]);
    let wide = scalar_fn("MULT", [col("I18"), col("I18")]);
    let exact = |value: &str| lit("literal_exactnumeric", value);
    for (label, expr, expected) in [
        (
            "two integers of at most 15 digits",
            div(col("I"), num_lit(7)),
            Float { double: true },
        ),
        (
            "a computed integer by 3",
            div(difference.clone(), num_lit(3)),
            Float { double: true },
        ),
        (
            "an integer by a text length",
            div(col("I"), scalar_fn("LENGTH", [col("S")])),
            Float { double: true },
        ),
        (
            "an integer literal by an integer",
            div(num_lit(7), col("I")),
            Float { double: true },
        ),
        (
            "a DOUBLE by 25",
            div(col("F"), num_lit(25)),
            Float { double: true },
        ),
        (
            "a DOUBLE beside a wide integer",
            div(col("F"), col("I18")),
            Float { double: true },
        ),
        (
            "a wide integer beside a DOUBLE",
            div(col("I18"), col("F")),
            Float { double: true },
        ),
        (
            "a NULL divisor",
            div(col("I"), null_lit()),
            Float { double: true },
        ),
        (
            "a DOUBLE math result",
            div(scalar_fn("SQRT", [col("I")]), num_lit(2)),
            Float { double: true },
        ),
        (
            "a rounded DOUBLE",
            div(scalar_fn("ROUND", [col("F"), num_lit(2)]), num_lit(2)),
            Float { double: true },
        ),
        (
            "an integer of 18 digits by 3",
            div(col("I18"), num_lit(3)),
            Float { double: false },
        ),
        (
            "a scaled DECIMAL by a column",
            div(col("N"), col("I")),
            Float { double: false },
        ),
        (
            "an integer by 25",
            div(col("I"), num_lit(25)),
            Exact("0.04"),
        ),
        (
            "a computed integer by 2",
            div(difference, num_lit(2)),
            Exact("0.5"),
        ),
        ("an integer by 1", div(col("I"), num_lit(1)), Exact("1")),
        (
            "an integer of 18 digits by 2",
            div(col("I18"), num_lit(2)),
            Exact("0.5"),
        ),
        (
            "a scaled DECIMAL by 1024",
            div(col("N"), num_lit(1024)),
            Exact("0.0009765625"),
        ),
        (
            "an integer by -4",
            div(col("I"), exact("-4")),
            Exact("(-0.25)"),
        ),
        ("an integer by 0.5", div(col("I"), exact("0.5")), Exact("2")),
        (
            "an integer by 2.50",
            div(col("I"), exact("2.50")),
            Exact("0.4"),
        ),
        (
            "an integer by 0.001",
            div(col("I"), exact("0.001")),
            Exact("1000"),
        ),
        (
            "a scaled DECIMAL by 100",
            div(col("N"), num_lit(100)),
            Exact("0.01"),
        ),
        (
            "a product past 36 digits by 2",
            div(wide, num_lit(2)),
            InExasol,
        ),
        (
            "a number of unknown type by 2",
            div(col("UNKNOWN"), num_lit(2)),
            InExasol,
        ),
    ] {
        assert_eq!(division(&expr), expected, "{label}: {:?}", render(&expr));
    }
}

/// Scenario: NULLIFZERO and ZEROIFNULL translate to NULLIF and COALESCE
/// Scenario: NULLIF translates to the DataFusion nullif call
/// Scenario: CASE expression translates to SQL CASE WHEN
#[test]
fn a_double_compares_with_zero_through_plus_zero_once() {
    let f = r#"CAST(CASE WHEN isnan("F") THEN NULL ELSE "F" END AS DOUBLE)"#;
    for (expr, expected) in [
        (
            scalar_fn("NULLIFZERO", [col("F")]),
            format!("nullif(({f} + 0), 0)"),
        ),
        (
            scalar_fn("NULLIF", [col("F"), col("G")]),
            format!(
                r#"nullif(({f} + 0), (CAST(CASE WHEN isnan("G") THEN NULL ELSE "G" END AS DOUBLE) + 0))"#
            ),
        ),
        (
            case_of(col("F"), [num_lit(0)], [num_lit(1), num_lit(2)]),
            r#"(CASE (CASE WHEN isnan("F") THEN NULL ELSE "F" END + 0) WHEN 0 THEN 1 ELSE 2 END)"#
                .to_string(),
        ),
        (
            scalar_fn("NULLIFZERO", [col("I")]),
            r#"nullif(CAST("I" AS DECIMAL(9,0)), 0)"#.to_string(),
        ),
    ] {
        assert_eq!(render(&expr).unwrap(), expected);
    }
    // Each level renders its input once, so the SQL grows with the depth, not exponentially.
    let mut nested = col("F");
    for _ in 0..8 {
        nested = scalar_fn("NULLIFZERO", [nested]);
        nested = case_of(
            nested,
            [num_lit(0), num_lit(1)],
            [num_lit(2), num_lit(3), num_lit(4)],
        );
    }
    let sql = render(&nested).unwrap();
    assert_eq!(sql.matches(r#"isnan("F")"#).count(), 1, "{sql}");
}

/// Scenario: Math scalar functions translate to DataFusion math calls
#[test]
fn sign_computes_exasol_decimal_1_0_over_every_number() {
    let sign_of = |column| scalar_fn("SIGN", [col(column)]);
    for column in ["F", "I", "N"] {
        assert_eq!(
            type_of(&sign_of(column)),
            Inferred::Exact(ExasolType::decimal(1, 0)),
            "{column}"
        );
        // DataFusion's signum keeps a DOUBLE: past 2^53 an integer plus it loses the last digit.
        let sql = render(&sign_of(column)).unwrap();
        assert!(
            sql.starts_with("CAST(signum(") && sql.ends_with(" AS DECIMAL(1,0))"),
            "{sql}"
        );
    }
    let divided = scalar_fn("FLOAT_DIV", [sign_of("F"), num_lit(3)]);
    assert!(render(&divided).is_ok(), "{:?}", render(&divided));
}

/// Scenario: FLOAT_DIV renders true float division in the DataFusion dialect
#[test]
fn a_quotient_divides_again_in_the_scan() {
    let div = |left: Json, right: Json| scalar_fn("FLOAT_DIV", [left, right]);
    for (label, quotient, double) in [
        ("a DOUBLE by an integer", div(col("F"), num_lit(3)), true),
        (
            "an integer by a literal with a factor 3",
            div(col("I"), num_lit(3)),
            true,
        ),
        ("an integer by an integer", div(col("I"), col("I")), true),
        ("an integer by 25", div(col("I"), num_lit(25)), false),
    ] {
        assert_eq!(type_of(&quotient) == DOUBLE, double, "{label}");
        let chained = div(quotient, num_lit(7));
        assert!(
            render(&chained).is_ok(),
            "{label}, divided by 7: {:?}",
            render(&chained)
        );
    }
}

/// Scenario: Arithmetic operators translate to binary SQL expressions
/// Scenario: A stored integer or 32-bit float computes in its Exasol type
#[test]
fn arithmetic_operators_render_with_exasol_typed_operands() {
    let i = r#"CAST("I" AS DECIMAL(9,0))"#;
    let f = format!("CAST({F_AS_NULL} AS DOUBLE)");
    for (expr, expected) in [
        (
            scalar_fn("ADD", [col("I"), num_lit(1)]),
            format!("({i} + 1)"),
        ),
        (
            scalar_fn("SUB", [num_lit(1), col("I")]),
            format!("(1 - {i})"),
        ),
        (
            scalar_fn("MULT", [col("I"), col("I")]),
            format!("({i} * {i})"),
        ),
        (scalar_fn("NEG", [col("I")]), format!("(-{i})")),
        (
            scalar_fn("ADD", [col("F"), num_lit(1)]),
            format!("({f} + 1)"),
        ),
        (
            scalar_fn("ADD", [col("N"), col("N")]),
            r#"("N" + "N")"#.into(),
        ),
        (
            scalar_fn("ROUND", [col("F"), num_lit(2)]),
            format!("round({f}, 2)"),
        ),
    ] {
        assert_eq!(render(&expr).unwrap(), expected, "{expr}");
    }
    // A bare column compared with a literal stays bare, so statistics still prune it.
    assert_eq!(
        render(&predicate_equal(col("I"), num_lit(5))).unwrap(),
        r#"("I" = 5)"#
    );
}

/// Scenario: Arithmetic operators translate to binary SQL expressions
#[test]
fn integer_arithmetic_derives_exasol_precision() {
    let i36 = || {
        lit(
            "literal_exactnumeric",
            "100000000000000000000000000000000000",
        )
    };
    for (expr, expected) in [
        (scalar_fn("SUB", [col("I"), col("I18")]), integer(19)),
        (scalar_fn("ADD", [col("I"), num_lit(1)]), integer(10)),
        (scalar_fn("MULT", [col("I"), col("I")]), integer(18)),
        (scalar_fn("MULT", [col("I"), num_lit(3)]), integer(10)),
        (scalar_fn("NEG", [col("I")]), integer(9)),
        (scalar_fn("ABS", [col("I18")]), integer(18)),
        (scalar_fn("MOD", [col("I18"), col("I")]), integer(9)),
        (scalar_fn("FLOOR", [col("I")]), integer(9)),
        (scalar_fn("CEIL", [col("I")]), integer(9)),
        (scalar_fn("TRUNC", [col("I")]), integer(9)),
        (scalar_fn("ROUND", [col("I")]), integer(9)),
        (scalar_fn("LENGTH", [col("S")]), integer(9)),
        (scalar_fn("OCTET_LENGTH", [col("S")]), integer(9)),
        (scalar_fn("DAYS_BETWEEN", [col("D"), col("TS")]), integer(9)),
        (scalar_fn("SUB", [col("D"), col("D")]), integer(9)),
    ] {
        assert_eq!(inferred(&expr), expected, "{expr}");
    }
    // Beyond Exasol's 36 digits, or with a digit count, the precision is not derived.
    for expr in [
        scalar_fn("ADD", [i36(), col("I")]),
        scalar_fn(
            "MULT",
            [col("I18"), scalar_fn("MULT", [col("I18"), col("I")])],
        ),
        scalar_fn("ROUND", [col("I"), num_lit(-2)]),
        scalar_fn("ADD", [col("I"), null_lit()]),
    ] {
        assert_eq!(inferred(&expr), Inferred::Kind(Kind::Integer), "{expr}");
    }
    assert_eq!(
        inferred(&scalar_fn("MULT", [col("I18"), col("I18")])),
        integer(36)
    );
    assert_eq!(
        inferred(&scalar_fn("ADD", [col("F"), col("I")])),
        Inferred::Exact(ExasolType::DoublePrecision)
    );
}

/// `function` applied `depth` times around `leaf`, each call taking the previous one and `extra`.
fn nested_calls(function: &str, depth: usize, leaf: Json, extra: &[Json]) -> Json {
    (0..depth).fold(leaf, |inner, _| {
        scalar_fn(
            function,
            std::iter::once(inner).chain(extra.iter().cloned()),
        )
    })
}

/// Runs `test` on a 64 MiB stack, the stack the adapter types a pushdown request on.
fn on_adapter_stack(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(test)
        .expect("spawn a test thread")
        .join()
        .expect("the test thread passes");
}

/// Scenario: An expression nested past the nesting cap runs in Exasol
#[test]
fn an_expression_past_the_nesting_cap_declines() {
    on_adapter_stack(an_expression_past_the_nesting_cap_declines_body);
}

fn an_expression_past_the_nesting_cap_declines_body() {
    // Each ABS takes two levels: its call and the CAST of its integer argument.
    let within = nested_calls("ABS", 50, col("I"), &[]);
    let past = nested_calls("ABS", 150, col("I"), &[]);

    assert!(
        render(&within).is_ok(),
        "50 nested ABS calls stay in the scan"
    );
    let error = render(&past).unwrap_err().to_string();
    assert!(
        error.contains("the scan cannot compute this expression")
            && error.contains(&format!("nests past {SCAN_SQL_NESTING_CAP} levels")),
        "{error}"
    );
    let filter = compare("predicate_greater", past, num_lit(0));
    assert!(
        ScanTyping::new(&columns(), ExasolVersion::Exasol2025)
            .render_filter(&ast(&filter))
            .is_err(),
        "a filter root declines too"
    );
}

fn passes_size_budget(error: &UdfError) -> bool {
    error.to_string().contains(&format!(
        "passes the scan SQL size budget of {SCAN_SQL_SIZE_BUDGET} bytes"
    ))
}

/// Scenario: An expression whose scan SQL outgrows the size budget runs in Exasol
#[test]
fn a_duplicating_rewrite_declines_at_the_size_budget() {
    on_adapter_stack(|| {
        // GREATEST writes each argument into its NULL guard and its call, so 40 levels would
        // take 2^40 copies of the column.
        let deep = nested_calls("GREATEST", 40, col("I"), &[num_lit(1)]);
        let error = render(&deep).unwrap_err();
        assert!(passes_size_budget(&error), "{error}");
        assert!(render(&nested_calls("GREATEST", 4, col("I"), &[num_lit(1)])).is_ok());
    });
}

/// Scenario: An expression whose scan SQL outgrows the size budget runs in Exasol
#[test]
fn a_wide_node_declines_before_assembling_past_the_size_budget() {
    let long = "x".repeat(4096);
    let long_operands = || (0..300).map(|_| str_lit(&long));
    let long_subject = || scalar_fn("CONCAT", [col("S"), str_lit(&"y".repeat(30_000))]);
    // A TIMESTAMP(9) subject meets each TIMESTAMP(6) value in nanoseconds, one comparison each.
    let long_nanos = || case_of(long_subject(), [str_lit("v")], [col("TS9"), col("TS9")]);
    let cases = [
        ("GREATEST", scalar_fn("GREATEST", long_operands())),
        ("CONCAT", scalar_fn("CONCAT", long_operands())),
        ("IN list", in_list(long_nanos(), (0..40).map(|_| col("TS")))),
        (
            "simple CASE",
            case_of(
                long_nanos(),
                (0..40).map(|_| col("TS")),
                (0..41).map(|_| num_lit(1)),
            ),
        ),
    ];
    for (shape, expr) in cases {
        match render(&expr) {
            Err(error) if passes_size_budget(&error) => {}
            Err(error) => panic!("{shape} declined for another reason: {error}"),
            Ok(sql) => panic!("{shape} rendered {} bytes past the size budget", sql.len()),
        }
    }
    let short_chain = scalar_fn("CONCAT", (0..2000).map(|_| col("S")));
    assert!(
        render(&short_chain).is_ok(),
        "2,000 short operands fit the budget"
    );
}

/// Scenario: A filter past the size budget runs whole in Exasol
#[test]
fn a_list_written_as_is_charges_no_expanded_comparisons() {
    let values = || (2..1_102).map(num_lit);
    let in_sql = render(&in_list(col("I"), values())).expect("a compact IN list fits the budget");
    assert!(in_sql.starts_with(r#"("I" IN (2, 3,"#), "{in_sql}");
    let cased = case_of(col("I"), values(), (0..1_101).map(|_| num_lit(1)));
    assert!(
        render(&cased).is_ok(),
        "a compact simple CASE fits the budget"
    );
}

/// Scenario: A filter past the size budget runs whole in Exasol
#[test]
fn a_budget_decline_keeps_the_whole_filter_in_exasol() {
    let typed = columns();
    let typing = ScanTyping::new(&typed, ExasolVersion::Exasol2025);
    let guard = || compare("predicate_greater", col("I"), num_lit(1));
    let declined_like = || date_like(col("N"));
    assert_eq!(
        typing.render_conjuncts(&[ast(&guard()), ast(&declined_like())]),
        Some(vec![Some(r#"("I" > 1)"#.to_string()), None]),
        "another decline costs only its own conjunct"
    );
    on_adapter_stack(move || {
        let past_budget = compare(
            "predicate_notequal",
            nested_calls("GREATEST", 40, col("I"), &[num_lit(1)]),
            num_lit(1),
        );
        let typed = columns();
        let typing = ScanTyping::new(&typed, ExasolVersion::Exasol2025);
        assert_eq!(
            typing.render_conjuncts(&[ast(&past_budget), ast(&guard())]),
            None,
            "a conjunct past the budget keeps its neighbours beside it in Exasol"
        );
    });
    let long = "z".repeat(150_000);
    let wide: Vec<Expr> = (0..8)
        .map(|_| ast(&compare("predicate_notequal", col("S"), str_lit(&long))))
        .collect();
    assert!(typing.render_conjuncts(&wide[..1]).is_some());
    assert_eq!(
        typing.render_conjuncts(&wide),
        None,
        "conjuncts that together pass the budget run in Exasol"
    );

    // Conjuncts whose own sizes fit the budget but whose `AND` joining and grouping pass it.
    let near = ast(&compare(
        "predicate_notequal",
        col("S"),
        str_lit(&"z".repeat(1_000)),
    ));
    let size = typing
        .render_conjuncts(std::slice::from_ref(&near))
        .unwrap()[0]
        .as_ref()
        .unwrap()
        .len();
    let joined = |count: usize| conjoin_scan_filters(vec!["x".repeat(size); count]).unwrap();
    let over = SCAN_SQL_SIZE_BUDGET / size;
    assert!(
        joined(over).len() > SCAN_SQL_SIZE_BUDGET,
        "the joining passes the budget"
    );
    assert_eq!(typing.render_conjuncts(&vec![near.clone(); over]), None);
    let fits = SCAN_SQL_SIZE_BUDGET / (size + " AND ".len() + 2);
    let kept = typing
        .render_conjuncts(&vec![near; fits])
        .expect("the joined filter fits");
    let kept = conjoin_scan_filters(kept.into_iter().flatten().collect()).unwrap();
    assert!(kept.len() <= SCAN_SQL_SIZE_BUDGET, "{}", kept.len());
}

/// Scenario: CONCAT translates to a NULL-skipping DataFusion concat call
#[test]
fn a_concat_chain_renders_one_flat_concat_call() {
    // Exasol sends `s || '-' || i || b` as nested CONCAT nodes.
    let nested = scalar_fn(
        "CONCAT",
        [
            col("S"),
            scalar_fn(
                "CONCAT",
                [str_lit("-"), scalar_fn("CONCAT", [col("I"), col("B")])],
            ),
        ],
    );
    let flat = scalar_fn("CONCAT", [col("S"), str_lit("-"), col("I"), col("B")]);

    let sql = render(&nested).unwrap();
    assert_eq!(sql, render(&flat).unwrap());
    assert_eq!(sql.matches("concat(").count(), 1, "{sql}");
    assert!(
        sql.starts_with("nullif(concat(") && sql.ends_with("), '')"),
        "{sql}"
    );
}

/// Scenario: Arithmetic operators translate to binary SQL expressions
#[test]
fn an_arithmetic_chain_renders_without_per_step_parentheses() {
    let add = |a: Json, b: Json| scalar_fn("ADD", [a, b]);
    let sub = |a: Json, b: Json| scalar_fn("SUB", [a, b]);
    let two = render(&add(col("F"), col("G"))).unwrap();
    let (f, g) = two[1..two.len() - 1].split_once(" + ").unwrap();

    assert_eq!(
        render(&sub(add(col("F"), col("G")), col("F"))).unwrap(),
        format!("({f} + {g} - {f})")
    );
    assert_eq!(
        render(&sub(col("F"), sub(col("G"), col("F")))).unwrap(),
        format!("({f} - CAST(({g} - {f}) AS DOUBLE))"),
        "a right operand keeps its own rendering"
    );
    let integers = render(&add(add(col("I"), col("I")), col("I"))).unwrap();
    assert!(
        integers.starts_with("(CAST((") && integers.contains(") AS DECIMAL(10,0)) + "),
        "an exact-integer left operand keeps its CAST while its precision is at most 36: {integers}"
    );
}

/// Scenario: A stored integer or 32-bit float computes in its Exasol type
#[test]
fn a_double_chain_casts_only_its_leaves() {
    let chain = (0..3).fold(col("F"), |left, _| scalar_fn("ADD", [left, col("G")]));
    let sql = render(&chain).unwrap();
    assert_eq!(sql.matches("CAST(").count(), 4, "one CAST per leaf: {sql}");
    assert_eq!(sql.matches(" + ").count(), 3, "{sql}");
    assert!(!sql.contains("(("), "no parentheses per step: {sql}");
}

/// Scenario: A pushed function whose result is not finite fails the query
#[test]
fn a_double_multiplication_chain_checks_only_its_outermost_product() {
    let mult = |a: Json, b: Json| scalar_fn("MULT", [a, b]);
    let two = render(&mult(col("F"), col("G"))).unwrap();
    let body = two
        .strip_prefix(&format!("{CHECKED_FINITE_FN}(("))
        .and_then(|rest| rest.strip_suffix("), 'MULT')"))
        .unwrap();
    let (f, g) = body.split_once(" * ").unwrap();

    assert_eq!(
        render(&mult(mult(col("F"), col("G")), col("F"))).unwrap(),
        format!("{CHECKED_FINITE_FN}(({f} * {g} * {f}), 'MULT')")
    );
    let integers = render(&mult(mult(col("I"), col("I")), col("I"))).unwrap();
    assert!(!integers.contains(CHECKED_FINITE_FN), "{integers}");
}

/// Scenario: A function that keeps its argument non-empty adds no empty-string wrapper
#[test]
fn a_function_that_keeps_its_argument_non_empty_adds_no_wrapper() {
    let call = |name: &str, argument: Json| scalar_fn(name, [argument]);
    let nested_lower = call("LOWER", call("LOWER", call("LOWER", col("S"))));
    assert_eq!(
        render(&nested_lower).unwrap(),
        r#"lower(lower(lower(nullif("S", ''))))"#
    );
    for name in ["UPPER", "LOWER", "INITCAP", "REVERSE"] {
        let sql = render(&call(name, col("S"))).unwrap();
        assert_eq!(
            sql,
            format!(r#"{}(nullif("S", ''))"#, name.to_lowercase()),
            "{name}"
        );
    }
    let rtrimmed = scalar_fn("RTRIM", [col("S"), col("S")]);
    let over_wrapped = render(&call("UPPER", rtrimmed.clone())).unwrap();
    assert!(
        over_wrapped.starts_with("upper(nullif(rtrim(") && !over_wrapped.starts_with("nullif("),
        "{over_wrapped}"
    );
    assert!(
        render(&rtrimmed).unwrap().starts_with("nullif(rtrim("),
        "a function that can return '' keeps its wrapper"
    );
    let over_text = render(&call("UPPER", col("I"))).unwrap();
    assert!(over_text.starts_with("upper(CAST("), "{over_text}");
    let over_case = render(&call(
        "UPPER",
        case_when(
            [compare("predicate_equal", col("I"), num_lit(1))],
            [col("S")],
        ),
    ))
    .unwrap();
    assert!(
        over_case.starts_with("nullif(upper("),
        "an argument not known free of '' keeps the wrapper: {over_case}"
    );
}
