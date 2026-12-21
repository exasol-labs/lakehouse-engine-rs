use super::*;
use crate::exasol_type::ExasolType;
use crate::{Clock, CompareOp, Literal};

const USER: &str = "alice@corp.net";

fn declared(name: &str, ty: Option<ExasolType>) -> FilterColumn {
    FilterColumn {
        name: name.to_string(),
        column: Column::new(name.to_uppercase()),
        ty,
    }
}

fn columns() -> Vec<FilterColumn> {
    vec![
        declared("id", Some(ExasolType::decimal(18, 0))),
        declared("score", Some(ExasolType::DoublePrecision)),
        declared("region", Some(ExasolType::WIDEST_VARCHAR)),
        declared("active", Some(ExasolType::Boolean)),
        declared("day", Some(ExasolType::Date)),
        declared("seen", Some(ExasolType::timestamp(6))),
        declared("payload", None),
    ]
}

fn parse(filter: &str) -> Result<Expr, String> {
    parse_trino_row_filter(filter, &columns(), USER)
}

/// The Exasol SQL of the parsed `filter`.
fn exasol(filter: &str) -> String {
    let expr = parse(filter).unwrap_or_else(|reason| panic!("{filter}: {reason}"));
    crate::exasol_sql(&expr).unwrap_or_else(|e| panic!("{filter}: {e}"))
}

fn col(name: &str) -> Expr {
    Expr::Column(Column::new(name.to_uppercase()))
}

fn lit(literal: Literal) -> Expr {
    Expr::Literal(literal)
}

fn exact(text: &str) -> Expr {
    lit(Literal::ExactNumeric(text.to_string()))
}

fn string(text: &str) -> Expr {
    lit(Literal::String(text.to_string()))
}

fn region_eu() -> Expr {
    Expr::compare(CompareOp::Equal, col("region"), string("EU"))
}

#[test]
fn every_supported_construct_parses_to_its_expression() {
    let in_list = || Expr::InList {
        expression: Box::new(col("region")),
        values: vec![string("EU"), string("US")],
    };
    let between = || Expr::Between {
        expression: Box::new(col("id")),
        low: Box::new(exact("1")),
        high: Box::new(exact("10")),
    };
    for (filter, expected) in [
        ("region = 'EU'", region_eu()),
        (
            "id <> 1",
            Expr::compare(CompareOp::NotEqual, col("id"), exact("1")),
        ),
        (
            "id < 1",
            Expr::compare(CompareOp::Less, col("id"), exact("1")),
        ),
        (
            "id <= 1",
            Expr::compare(CompareOp::LessEqual, col("id"), exact("1")),
        ),
        (
            "id > -1",
            Expr::compare(CompareOp::Greater, col("id"), exact("-1")),
        ),
        (
            "id >= 1.5",
            Expr::compare(CompareOp::GreaterEqual, col("id"), exact("1.5")),
        ),
        (
            "score < 1e3",
            Expr::compare(
                CompareOp::Less,
                col("score"),
                lit(Literal::Double("1e3".into())),
            ),
        ),
        (
            "active = TRUE",
            Expr::compare(CompareOp::Equal, col("active"), lit(Literal::Bool(true))),
        ),
        ("active", col("active")),
        (
            "region = 'EU' AND id = 1",
            Expr::And(vec![
                region_eu(),
                Expr::compare(CompareOp::Equal, col("id"), exact("1")),
            ]),
        ),
        (
            "region = 'EU' OR NOT active",
            Expr::Or(vec![region_eu(), Expr::Not(Box::new(col("active")))]),
        ),
        ("(region = 'EU')", region_eu()),
        ("region IN ('EU', 'US')", in_list()),
        ("region NOT IN ('EU', 'US')", Expr::Not(Box::new(in_list()))),
        ("id BETWEEN 1 AND 10", between()),
        ("id NOT BETWEEN 1 AND 10", Expr::Not(Box::new(between()))),
        ("region IS NULL", Expr::IsNull(Box::new(col("region")))),
        (
            "region IS NOT NULL",
            Expr::IsNotNull(Box::new(col("region"))),
        ),
        (
            "region = NULL",
            Expr::compare(CompareOp::Equal, col("region"), lit(Literal::Null)),
        ),
        // Exasol reads '' as NULL, so the filter does too.
        (
            "region = ''",
            Expr::compare(CompareOp::Equal, col("region"), lit(Literal::Null)),
        ),
        (
            "region = 'it''s'",
            Expr::compare(CompareOp::Equal, col("region"), string("it's")),
        ),
    ] {
        assert_eq!(parse(filter), Ok(expected), "{filter}");
    }
}

#[test]
fn each_trino_form_renders_as_its_exasol_form() {
    for (filter, expected) in [
        // LIKE
        ("region LIKE 'E%'", r#"("REGION" LIKE 'E%')"#),
        ("region NOT LIKE 'E_'", r#"(NOT ("REGION" LIKE 'E_'))"#),
        (
            "region LIKE 'E#%' ESCAPE '#'",
            r#"("REGION" LIKE 'E#%' ESCAPE '#')"#,
        ),
        // String functions
        ("lower(region) = 'eu'", r#"(LOWER("REGION") = 'eu')"#),
        (
            "upper(trim(region)) = 'EU'",
            r#"(UPPER(TRIM("REGION")) = 'EU')"#,
        ),
        ("ltrim(region) = 'EU'", r#"(LTRIM("REGION") = 'EU')"#),
        ("rtrim(region) = 'EU'", r#"(RTRIM("REGION") = 'EU')"#),
        (
            "trim(BOTH 'x' FROM region) = 'EU'",
            r#"(TRIM("REGION", 'x') = 'EU')"#,
        ),
        (
            "trim(LEADING 'x' FROM region) = 'EU'",
            r#"(LTRIM("REGION", 'x') = 'EU')"#,
        ),
        (
            "trim(TRAILING 'x' FROM region) = 'EU'",
            r#"(RTRIM("REGION", 'x') = 'EU')"#,
        ),
        ("length(region) = 2", r#"(LENGTH("REGION") = 2)"#),
        (
            "substr(region, 1, 1) = 'E'",
            r#"(SUBSTR("REGION", 1, 1) = 'E')"#,
        ),
        ("substr(region, 2) = 'U'", r#"(SUBSTR("REGION", 2) = 'U')"#),
        (
            r#""substr"(region, 2) = 'U'"#,
            r#"(SUBSTR("REGION", 2) = 'U')"#,
        ),
        (r#""trim"(region) = 'EU'"#, r#"(TRIM("REGION") = 'EU')"#),
        (
            "substring(region FROM 2 FOR 1) = 'U'",
            r#"(SUBSTR("REGION", 2, 1) = 'U')"#,
        ),
        (
            "replace(region, 'E', 'e') = 'eU'",
            r#"(REPLACE("REGION", 'E', 'e') = 'eU')"#,
        ),
        ("reverse(region) = 'UE'", r#"(REVERSE("REGION") = 'UE')"#),
        (
            "lpad(region, 3, '*') = '*EU'",
            r#"(LPAD("REGION", 3, '*') = '*EU')"#,
        ),
        (
            "rpad(region, 3, '*') = 'EU*'",
            r#"(RPAD("REGION", 3, '*') = 'EU*')"#,
        ),
        ("strpos(region, 'U') = 2", r#"(INSTR("REGION", 'U') = 2)"#),
        (
            "position('U' IN region) = 2",
            r#"(INSTR("REGION", 'U') = 2)"#,
        ),
        ("region || 'x' = 'EUx'", r#"(("REGION" || 'x') = 'EUx')"#),
        (
            "concat(region, 'x', 'y') = 'EUxy'",
            r#"(("REGION" || 'x' || 'y') = 'EUxy')"#,
        ),
        // Arithmetic
        ("id + 1 = 2", r#"(("ID" + 1) = 2)"#),
        ("id - 1 = 0", r#"(("ID" - 1) = 0)"#),
        ("-id = -1", r#"((-"ID") = -1)"#),
        ("id * 2 = 2", r#"(("ID" * 2) = 2)"#),
        ("id / 2 = 0.5", r#"(("ID" / 2) = 0.5)"#),
        ("id % 2 = 1", r#"(MOD("ID", 2) = 1)"#),
        ("mod(id, 2) = 1", r#"(MOD("ID", 2) = 1)"#),
        ("abs(score) > 1", r#"(ABS("SCORE") > 1)"#),
        // CAST
        (
            "CAST(id AS varchar) = '1'",
            r#"(CAST("ID" AS VARCHAR(2000000)) = '1')"#,
        ),
        (
            "CAST(id AS varchar(3)) = '1'",
            r#"(CAST("ID" AS VARCHAR(3)) = '1')"#,
        ),
        (
            "CAST(score AS integer) = 1",
            r#"(CAST("SCORE" AS DECIMAL(18,0)) = 1)"#,
        ),
        (
            "CAST(score AS bigint) = 1",
            r#"(CAST("SCORE" AS DECIMAL(36,0)) = 1)"#,
        ),
        (
            "CAST(score AS smallint) = 1",
            r#"(CAST("SCORE" AS DECIMAL(9,0)) = 1)"#,
        ),
        (
            "CAST(score AS tinyint) = 1",
            r#"(CAST("SCORE" AS DECIMAL(3,0)) = 1)"#,
        ),
        (
            "CAST(score AS decimal(5,2)) = 1",
            r#"(CAST("SCORE" AS DECIMAL(5,2)) = 1)"#,
        ),
        (
            "CAST(id AS double) = 1",
            r#"(CAST("ID" AS DOUBLE PRECISION) = 1)"#,
        ),
        (
            "CAST(id AS real) = 1",
            r#"(CAST("ID" AS DOUBLE PRECISION) = 1)"#,
        ),
        ("CAST(id AS boolean)", r#"CAST("ID" AS BOOLEAN)"#),
        (
            "CAST(seen AS date) = DATE '2024-01-01'",
            r#"(CAST("SEEN" AS DATE) = DATE '2024-01-01')"#,
        ),
        (
            "CAST(day AS timestamp) = TIMESTAMP '2024-01-01 00:00:00'",
            r#"(CAST("DAY" AS TIMESTAMP) = TIMESTAMP '2024-01-01 00:00:00')"#,
        ),
        (
            "CAST(day AS timestamp(6)) = TIMESTAMP '2024-01-01 00:00:00'",
            r#"(CAST("DAY" AS TIMESTAMP(6)) = TIMESTAMP '2024-01-01 00:00:00')"#,
        ),
        // CASE, COALESCE, NULLIF, if
        (
            "CASE WHEN id > 1 THEN 'a' ELSE 'b' END = 'a'",
            r#"((CASE WHEN ("ID" > 1) THEN 'a' ELSE 'b' END) = 'a')"#,
        ),
        (
            "CASE id WHEN 1 THEN TRUE ELSE FALSE END",
            r#"(CASE "ID" WHEN 1 THEN TRUE ELSE FALSE END)"#,
        ),
        (
            "coalesce(region, 'x') = 'x'",
            r#"((CASE WHEN ("REGION" IS NOT NULL) THEN "REGION" ELSE 'x' END) = 'x')"#,
        ),
        (
            "coalesce(id, score, 0) = 0",
            r#"((CASE WHEN ("ID" IS NOT NULL) THEN "ID" WHEN ("SCORE" IS NOT NULL) THEN "SCORE" ELSE 0 END) = 0)"#,
        ),
        ("nullif(id, 0) IS NULL", r#"(NULLIF("ID", 0) IS NULL)"#),
        (
            "if(active, 1, 0) = 1",
            r#"((CASE WHEN "ACTIVE" THEN 1 ELSE 0 END) = 1)"#,
        ),
        (
            "if(id > 1, 'y') = 'y'",
            r#"((CASE WHEN ("ID" > 1) THEN 'y' END) = 'y')"#,
        ),
        // Dates and timestamps
        ("day = DATE '2024-02-29'", r#"("DAY" = DATE '2024-02-29')"#),
        (
            "seen >= TIMESTAMP '2024-01-01 00:00:00.000001'",
            r#"("SEEN" >= TIMESTAMP '2024-01-01 00:00:00.000001')"#,
        ),
        (
            "seen >= TIMESTAMP '2024-01-01'",
            r#"("SEEN" >= TIMESTAMP '2024-01-01 00:00:00')"#,
        ),
        (
            "seen >= TIMESTAMP '2024-01-01 09:00:00 +09:00'",
            r#"("SEEN" >= TIMESTAMP '2024-01-01 00:00:00')"#,
        ),
        (
            "seen >= TIMESTAMP '2024-01-01 00:30:00.5 UTC'",
            r#"("SEEN" >= TIMESTAMP '2024-01-01 00:30:00.5')"#,
        ),
        (
            "seen >= TIMESTAMP '2024-01-01 01:00:00 -02:00'",
            r#"("SEEN" >= TIMESTAMP '2024-01-01 03:00:00')"#,
        ),
        (
            "seen >= DATE '2024-01-01'",
            r#"("SEEN" >= DATE '2024-01-01')"#,
        ),
        (
            "day IN (DATE '2024-01-01', DATE '2024-01-02')",
            r#"("DAY" IN (DATE '2024-01-01', DATE '2024-01-02'))"#,
        ),
        (
            "day + INTERVAL '1' DAY = DATE '2024-03-01'",
            r#"(ADD_DAYS("DAY", 1) = DATE '2024-03-01')"#,
        ),
        (
            "day - INTERVAL '30' DAY < DATE '2024-03-01'",
            r#"(ADD_DAYS("DAY", -30) < DATE '2024-03-01')"#,
        ),
        (
            "seen + INTERVAL '2' HOUR > seen",
            r#"(ADD_HOURS("SEEN", 2) > "SEEN")"#,
        ),
        (
            "seen - INTERVAL '5' MINUTE > seen",
            r#"(ADD_MINUTES("SEEN", -5) > "SEEN")"#,
        ),
        (
            "date_add('week', 1, day) = DATE '2024-03-07'",
            r#"(ADD_WEEKS("DAY", 1) = DATE '2024-03-07')"#,
        ),
        (
            "date_add('hour', -1, seen) < seen",
            r#"(ADD_HOURS("SEEN", -1) < "SEEN")"#,
        ),
        (
            "date_diff('day', day, DATE '2024-03-01') = 1",
            r#"(DAYS_BETWEEN(DATE '2024-03-01', "DAY") = 1)"#,
        ),
        (
            "date_diff('hour', seen, TIMESTAMP '2024-01-01 02:00:00') = 2",
            r#"(HOURS_BETWEEN(TIMESTAMP '2024-01-01 02:00:00', "SEEN") = 2)"#,
        ),
        (
            "date_trunc('month', day) = DATE '2024-01-01'",
            r#"(DATE_TRUNC('month', "DAY") = DATE '2024-01-01')"#,
        ),
        ("year(day) = 2024", r#"(YEAR("DAY") = 2024)"#),
        ("hour(seen) = 23", r#"(HOUR("SEEN") = 23)"#),
        (
            "EXTRACT(MONTH FROM day) = 2",
            r#"(EXTRACT(MONTH FROM "DAY") = 2)"#,
        ),
        // current_user is the mapped Trino user.
        ("region = current_user", r#"("REGION" = 'alice@corp.net')"#),
        (
            "region IN (current_user, 'bob')",
            r#"("REGION" IN ('alice@corp.net', 'bob'))"#,
        ),
    ] {
        assert_eq!(exasol(filter), expected, "{filter}");
    }
}

/// The clock of the call on the right of the comparison `filter` parses to.
fn right_clock(filter: &str, declared: &[FilterColumn]) -> Option<Clock> {
    let Ok(Expr::Compare { right, .. }) = parse_trino_row_filter(filter, declared, USER) else {
        panic!("{filter} parses to a comparison");
    };
    let Expr::Scalar(call) = *right else {
        panic!("{filter}: the right operand is a call");
    };
    assert!(call.arguments().is_empty(), "{filter}");
    call.clock()
}

#[test]
fn a_clock_function_parses_to_the_call_the_adapter_folds() {
    for (filter, clock) in [
        ("day < current_date", Clock::CurrentDate),
        ("seen < current_timestamp", Clock::CurrentTimestamp),
        ("seen < localtimestamp", Clock::LocalTimestamp),
        ("seen < now()", Clock::CurrentTimestamp),
    ] {
        assert_eq!(right_clock(filter, &columns()), Some(clock), "{filter}");
    }
}

#[test]
fn an_identifier_resolves_without_regard_to_letter_case_quoted_or_not() {
    let secret = vec![declared("secret", Some(ExasolType::WIDEST_VARCHAR))];
    let expected = Expr::compare(CompareOp::Equal, col("secret"), string("x"));
    for filter in [
        "secret = 'x'",
        "SECRET = 'x'",
        "\"SECRET\" = 'x'",
        "\"Secret\" = 'x'",
    ] {
        assert_eq!(
            parse_trino_row_filter(filter, &secret, USER),
            Ok(expected.clone()),
            "{filter}"
        );
    }
}

#[test]
fn each_unsupported_construct_is_refused_by_name() {
    for (filter, named) in [
        (
            "split_part(region, '-', 1) = 'E'",
            "the function split_part",
        ),
        ("lower(region, 1) = 'eu'", "calls lower with 2 arguments"),
        // The pushdown does not translate these Exasol functions, so no row filter reaches them.
        ("regexp_like(region, 'E.')", "the function regexp_like"),
        (
            "seen + INTERVAL '1' SECOND > seen",
            "an interval other than",
        ),
        ("day + INTERVAL '1' MONTH = day", "an interval other than"),
        ("day - INTERVAL '1' YEAR = day", "an interval other than"),
        (
            "date_add('second', 1, seen) > seen",
            "the unit 'second' of date_add",
        ),
        (
            "date_add('month', 1, day) > day",
            "the unit 'month' of date_add",
        ),
        (
            "date_add('year', 1, day) > day",
            "the unit 'year' of date_add",
        ),
        ("TRY_CAST(id AS varchar) = '1'", "TRY_CAST"),
        ("CAST(id AS json) IS NULL", "a cast to JSON"),
        ("CAST(id AS decimal) = 1", "a cast to DECIMAL"),
        (
            "date_add('quarter', 1, day) = day",
            "the unit 'quarter' of date_add",
        ),
        (
            "date_add(region, 1, day) = day",
            "a unit that is no string literal",
        ),
        (
            "day + INTERVAL '1-2' YEAR TO MONTH = day",
            "an interval other than",
        ),
        ("day + INTERVAL '1.5' DAY = day", "an interval other than"),
        (
            "region = INTERVAL '1' DAY",
            "an interval outside date arithmetic",
        ),
        (
            "seen = TIMESTAMP '2024-01-01 00:00:00 Asia/Tokyo'",
            "a time zone other than UTC or a fixed offset",
        ),
        ("day = DATE '2024-13-01'", "a date or timestamp literal"),
        (
            "seen = TIMESTAMP '+262142-12-31 23:59:59 -14:00'",
            "a date or timestamp literal",
        ),
        (
            "seen = TIMESTAMP '2024-01-01 23:59:60.5 +01:00'",
            "a date or timestamp literal",
        ),
        (
            "seen = TIMESTAMP '2024-01-01 00:00:00 +14:59'",
            "a time zone other than UTC or a fixed offset",
        ),
        ("concat(region) = 'x'", "calls concat with 1 arguments"),
        // sqlparser falls back to a plain call when its own SUBSTR form does not parse.
        (
            "substr(region, 1, 2, 3) = 'EU'",
            "calls substr with 4 arguments",
        ),
        (
            "EXTRACT(WEEK FROM day) = 1",
            "EXTRACT of a field other than",
        ),
        ("region ILIKE 'e%'", "ILIKE"),
        ("id IN (SELECT 1)", "a subquery"),
        ("EXISTS (SELECT 1)", "a subquery"),
        ("t.region = 'EU'", "a qualified column name"),
        (
            "active IS TRUE",
            "an expression outside the supported subset",
        ),
        (
            "region = 'EU' garbage",
            "does not parse as one SQL expression",
        ),
        (
            "region = 'EU'; DROP TABLE t",
            "does not parse as one SQL expression",
        ),
        ("", "does not parse as one SQL expression"),
        ("region", "a string operand where a boolean is expected"),
        (
            "id = (region = 'EU')",
            "a predicate where a value is expected",
        ),
    ] {
        let reason = parse(filter).expect_err(filter);
        assert!(reason.contains(named), "{filter}: {reason}");
        assert!(
            filter.is_empty() || !reason.contains(filter),
            "{filter}: a refusal never repeats the whole filter: {reason}"
        );
    }
}

#[test]
fn a_column_the_filter_cannot_resolve_or_compare_is_refused_by_name() {
    let mut twice = columns();
    twice.push(declared("Region", Some(ExasolType::WIDEST_VARCHAR)));
    for (filter, declared, named) in [
        ("nope = 1", columns(), "names no declared column 'nope'"),
        (
            "region = 'EU'",
            twice,
            "names 'region', which matches more than one declared column",
        ),
        ("payload = 'x'", columns(), "column 'payload', whose type"),
    ] {
        let reason = parse_trino_row_filter(filter, &declared, USER).expect_err(filter);
        assert!(reason.contains(named), "{filter}: {reason}");
    }
}

#[test]
fn operands_of_one_comparison_must_share_a_kind() {
    for filter in [
        "id = 'x'",
        "region = 1",
        "active = 1",
        "region IN ('EU', 1)",
        "id BETWEEN 1 AND 'x'",
        "id = region",
        "region = DATE '2024-01-01'",
        "day = 1",
        "CASE WHEN active THEN 1 ELSE 'x' END = 1",
        "coalesce(id, 'x') = 1",
        "id < current_date",
    ] {
        let reason = parse(filter).expect_err(filter);
        assert!(
            reason.contains(
                "operands that are not all numeric, all string, all boolean, or all date"
            ),
            "{filter}: {reason}"
        );
    }
    for filter in [
        "id = score",
        "id IN (1, 2.5, NULL)",
        "region BETWEEN NULL AND 'Z'",
        "day = seen",
        "seen > current_timestamp - INTERVAL '1' DAY",
        "day >= current_date - INTERVAL '7' DAY",
        "seen BETWEEN DATE '2024-01-01' AND TIMESTAMP '2024-02-01 00:00:00'",
        // Trino accepts these; the typed pass proves no exact type for them.
        "coalesce(day, seen) > TIMESTAMP '2024-01-01 00:00:00'",
        "CASE WHEN active THEN day ELSE seen END > TIMESTAMP '2024-01-01 00:00:00'",
        "nullif(day, seen) > DATE '2024-01-01'",
        "second(current_timestamp) < 30",
        "EXTRACT(SECOND FROM current_timestamp) < 30",
    ] {
        assert!(
            parse(filter).is_ok(),
            "{filter} compares operands of one kind"
        );
    }
}

#[test]
fn a_function_argument_must_have_the_kind_trino_takes() {
    for (filter, named) in [
        (
            "lower(id) = 'x'",
            "passes lower a numeric argument where a string is expected",
        ),
        (
            "length(day) = 1",
            "passes length a date or timestamp argument where a string is expected",
        ),
        (
            "abs(region) = 1",
            "passes abs a string argument where a numeric is expected",
        ),
        (
            "year(region) = 2024",
            "passes year a string argument where a date or timestamp is expected",
        ),
        (
            "id + region = 1",
            "passes + a string argument where a numeric is expected",
        ),
        (
            "region LIKE 1",
            "passes LIKE a numeric argument where a string is expected",
        ),
        (
            "day + 1 = day",
            "passes + a date or timestamp argument where a numeric is expected",
        ),
    ] {
        let reason = parse(filter).expect_err(filter);
        assert!(reason.contains(named), "{filter}: {reason}");
    }
}

#[test]
fn a_bare_now_names_a_column_and_now_with_parentheses_the_clock() {
    let mut declared_now = columns();
    declared_now.push(declared("now", Some(ExasolType::timestamp(6))));
    let filter = "now > TIMESTAMP '2024-01-01 00:00:00'";
    let expr = parse_trino_row_filter(filter, &declared_now, USER).expect(filter);
    assert_eq!(
        crate::exasol_sql(&expr).expect(filter),
        r#"("NOW" > TIMESTAMP '2024-01-01 00:00:00')"#
    );
    assert_eq!(
        right_clock("seen < now()", &declared_now),
        Some(Clock::CurrentTimestamp)
    );
}
