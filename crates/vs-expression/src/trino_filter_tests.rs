use super::*;
use crate::exasol_type::ExasolType;
use crate::{Clock, Literal};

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
        declared("now", Some(ExasolType::timestamp(6))),
        declared("secret", Some(ExasolType::WIDEST_VARCHAR)),
        declared("twin", Some(ExasolType::WIDEST_VARCHAR)),
        declared("TWIN", Some(ExasolType::WIDEST_VARCHAR)),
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

/// The rows of a case table: each line that is neither blank nor a `--` comment, split at `=>`.
fn cases(table: &str) -> impl Iterator<Item = (&str, &str)> {
    table
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("--"))
        .map(|line| {
            let (left, right) = line.split_once("=>").expect(line);
            (left.trim(), right.trim())
        })
}

#[test]
fn each_trino_form_renders_as_its_exasol_form() {
    for (filter, expected) in cases(
        r#"
        -- Comparisons, junctions, lists, and null tests
        region = 'EU' => ("REGION" = 'EU')
        id <> 1 => ("ID" <> 1)
        id < 1 => ("ID" < 1)
        id <= 1 => ("ID" <= 1)
        id > -1 => ("ID" > -1)
        id >= 1.5 => ("ID" >= 1.5)
        active = TRUE => ("ACTIVE" = TRUE)
        active => "ACTIVE"
        region = 'EU' AND id = 1 AND active => (("REGION" = 'EU') AND ("ID" = 1) AND "ACTIVE")
        region = 'EU' OR NOT active => (("REGION" = 'EU') OR (NOT "ACTIVE"))
        (region = 'EU') => ("REGION" = 'EU')
        region IN ('EU', 'US') => ("REGION" IN ('EU', 'US'))
        region NOT IN ('EU', 'US') => (NOT ("REGION" IN ('EU', 'US')))
        id BETWEEN 1 AND 10 => ("ID" BETWEEN 1 AND 10)
        id NOT BETWEEN 1 AND 10 => (NOT ("ID" BETWEEN 1 AND 10))
        region IS NULL => ("REGION" IS NULL)
        region IS NOT NULL => ("REGION" IS NOT NULL)
        region = NULL => ("REGION" = NULL)
        -- Exasol reads '' as NULL, so the filter does too.
        region = '' => ("REGION" = NULL)
        region = 'it''s' => ("REGION" = 'it''s')
        -- LIKE
        region LIKE 'E%' => ("REGION" LIKE 'E%')
        region NOT LIKE 'E_' => (NOT ("REGION" LIKE 'E_'))
        region LIKE 'E#%' ESCAPE '#' => ("REGION" LIKE 'E#%' ESCAPE '#')
        -- String functions
        lower(region) = 'eu' => (LOWER("REGION") = 'eu')
        upper(trim(region)) = 'EU' => (UPPER(TRIM("REGION")) = 'EU')
        ltrim(region, 'x') = 'EU' => (LTRIM("REGION", 'x') = 'EU')
        trim(BOTH 'x' FROM region) = 'EU' => (TRIM("REGION", 'x') = 'EU')
        trim(LEADING 'x' FROM region) = 'EU' => (LTRIM("REGION", 'x') = 'EU')
        trim(TRAILING 'x' FROM region) = 'EU' => (RTRIM("REGION", 'x') = 'EU')
        length(region) = 2 => (LENGTH("REGION") = 2)
        substr(region, 1, 1) = 'E' => (SUBSTR("REGION", 1, 1) = 'E')
        substr(region, 2) = 'U' => (SUBSTR("REGION", 2) = 'U')
        "substr"(region, 2) = 'U' => (SUBSTR("REGION", 2) = 'U')
        "trim"(region) = 'EU' => (TRIM("REGION") = 'EU')
        substring(region FROM 2 FOR 1) = 'U' => (SUBSTR("REGION", 2, 1) = 'U')
        replace(region, 'E', 'e') = 'eU' => (REPLACE("REGION", 'E', 'e') = 'eU')
        reverse(region) = 'UE' => (REVERSE("REGION") = 'UE')
        lpad(region, 3, '*') = '*EU' => (LPAD("REGION", 3, '*') = '*EU')
        rpad(region, 3, '*') = 'EU*' => (RPAD("REGION", 3, '*') = 'EU*')
        strpos(region, 'U') = 2 => (INSTR("REGION", 'U') = 2)
        position('U' IN region) = 2 => (INSTR("REGION", 'U') = 2)
        region || 'x' = 'EUx' => (("REGION" || 'x') = 'EUx')
        concat(region, 'x', 'y') = 'EUxy' => (("REGION" || 'x' || 'y') = 'EUxy')
        -- Arithmetic
        id + 1 = 2 => (("ID" + 1) = 2)
        id - 1 = 0 => (("ID" - 1) = 0)
        -id = -1 => ((-"ID") = -1)
        +id = 1 => ("ID" = 1)
        id * 2 = 2 => (("ID" * 2) = 2)
        id / 2 = 0.5 => (("ID" / 2) = 0.5)
        id % 2 = 1 => (MOD("ID", 2) = 1)
        mod(id, 2) = 1 => (MOD("ID", 2) = 1)
        abs(score) > 1 => (ABS("SCORE") > 1)
        -- CAST
        CAST(id AS varchar) = '1' => (CAST("ID" AS VARCHAR(2000000)) = '1')
        CAST(id AS varchar(3)) = '1' => (CAST("ID" AS VARCHAR(3)) = '1')
        CAST(score AS integer) = 1 => (CAST("SCORE" AS DECIMAL(18,0)) = 1)
        CAST(score AS bigint) = 1 => (CAST("SCORE" AS DECIMAL(36,0)) = 1)
        CAST(score AS smallint) = 1 => (CAST("SCORE" AS DECIMAL(9,0)) = 1)
        CAST(score AS tinyint) = 1 => (CAST("SCORE" AS DECIMAL(3,0)) = 1)
        CAST(score AS decimal(5,2)) = 1 => (CAST("SCORE" AS DECIMAL(5,2)) = 1)
        CAST(id AS double) = 1 => (CAST("ID" AS DOUBLE PRECISION) = 1)
        CAST(id AS real) = 1 => (CAST("ID" AS DOUBLE PRECISION) = 1)
        CAST(id AS boolean) => CAST("ID" AS BOOLEAN)
        CAST(seen AS date) = DATE '2024-01-01' => (CAST("SEEN" AS DATE) = DATE '2024-01-01')
        CAST(day AS timestamp) = TIMESTAMP '2024-01-01 00:00:00' => (CAST("DAY" AS TIMESTAMP) = TIMESTAMP '2024-01-01 00:00:00')
        CAST(day AS timestamp(6)) = TIMESTAMP '2024-01-01 00:00:00' => (CAST("DAY" AS TIMESTAMP(6)) = TIMESTAMP '2024-01-01 00:00:00')
        -- CASE, COALESCE, NULLIF, if
        CASE WHEN id > 1 THEN 'a' ELSE 'b' END = 'a' => ((CASE WHEN ("ID" > 1) THEN 'a' ELSE 'b' END) = 'a')
        CASE id WHEN 1 THEN TRUE ELSE FALSE END => (CASE "ID" WHEN 1 THEN TRUE ELSE FALSE END)
        coalesce(region, 'x') = 'x' => ((CASE WHEN ("REGION" IS NOT NULL) THEN "REGION" ELSE 'x' END) = 'x')
        coalesce(id, score, 0) = 0 => ((CASE WHEN ("ID" IS NOT NULL) THEN "ID" WHEN ("SCORE" IS NOT NULL) THEN "SCORE" ELSE 0 END) = 0)
        nullif(id, 0) IS NULL => (NULLIF("ID", 0) IS NULL)
        if(active, 1, 0) = 1 => ((CASE WHEN "ACTIVE" THEN 1 ELSE 0 END) = 1)
        if(id > 1, 'y') = 'y' => ((CASE WHEN ("ID" > 1) THEN 'y' END) = 'y')
        -- Dates and timestamps
        day = DATE '2024-02-29' => ("DAY" = DATE '2024-02-29')
        seen >= TIMESTAMP '2024-01-01 00:00:00.000001' => ("SEEN" >= TIMESTAMP '2024-01-01 00:00:00.000001')
        seen >= TIMESTAMP '2024-01-01' => ("SEEN" >= TIMESTAMP '2024-01-01 00:00:00')
        seen >= TIMESTAMP '2024-01-01 09:00:00 +09:00' => ("SEEN" >= TIMESTAMP '2024-01-01 00:00:00')
        seen >= TIMESTAMP '2024-01-01 00:30:00.5 UTC' => ("SEEN" >= TIMESTAMP '2024-01-01 00:30:00.5')
        seen >= TIMESTAMP '2024-01-01 01:00:00 -02:00' => ("SEEN" >= TIMESTAMP '2024-01-01 03:00:00')
        seen >= DATE '2024-01-01' => ("SEEN" >= DATE '2024-01-01')
        day IN (DATE '2024-01-01', DATE '2024-01-02') => ("DAY" IN (DATE '2024-01-01', DATE '2024-01-02'))
        day + INTERVAL '1' DAY = DATE '2024-03-01' => (ADD_DAYS("DAY", 1) = DATE '2024-03-01')
        day - INTERVAL '30' DAY < DATE '2024-03-01' => (ADD_DAYS("DAY", -30) < DATE '2024-03-01')
        seen + INTERVAL '2' HOUR > seen => (ADD_HOURS("SEEN", 2) > "SEEN")
        seen - INTERVAL '5' MINUTE > seen => (ADD_MINUTES("SEEN", -5) > "SEEN")
        date_add('week', 1, day) = DATE '2024-03-07' => (ADD_WEEKS("DAY", 1) = DATE '2024-03-07')
        date_add('hour', -1, seen) < seen => (ADD_HOURS("SEEN", -1) < "SEEN")
        date_diff('day', day, DATE '2024-03-01') = 1 => (DAYS_BETWEEN(DATE '2024-03-01', "DAY") = 1)
        date_diff('hour', seen, TIMESTAMP '2024-01-01 02:00:00') = 2 => (HOURS_BETWEEN(TIMESTAMP '2024-01-01 02:00:00', "SEEN") = 2)
        date_trunc('month', day) = DATE '2024-01-01' => (DATE_TRUNC('month', "DAY") = DATE '2024-01-01')
        year(day) = 2024 => (YEAR("DAY") = 2024)
        hour(seen) = 23 => (HOUR("SEEN") = 23)
        EXTRACT(MONTH FROM day) = 2 => (EXTRACT(MONTH FROM "DAY") = 2)
        -- A bare now names the column, and now() the clock.
        now > TIMESTAMP '2024-01-01 00:00:00' => ("NOW" > TIMESTAMP '2024-01-01 00:00:00')
        -- current_user is the mapped Trino user.
        region = current_user => ("REGION" = 'alice@corp.net')
        -- An identifier resolves without regard to letter case, quoted or not.
        secret = 'x' => ("SECRET" = 'x')
        SECRET = 'x' => ("SECRET" = 'x')
        "SECRET" = 'x' => ("SECRET" = 'x')
        "Secret" = 'x' => ("SECRET" = 'x')
        "#,
    ) {
        assert_eq!(exasol(filter), expected, "{filter}");
    }
}

/// The right operand of the comparison `filter` parses to.
fn right(filter: &str) -> Expr {
    let Ok(Expr::Compare { right, .. }) = parse(filter) else {
        panic!("{filter} parses to a comparison");
    };
    *right
}

#[test]
fn a_number_with_an_exponent_parses_as_a_double_and_any_other_as_an_exact_numeric() {
    for (filter, expected) in [
        ("id > -1", Literal::ExactNumeric("-1".into())),
        ("id >= 1.5", Literal::ExactNumeric("1.5".into())),
        ("score < 1e3", Literal::Double("1e3".into())),
    ] {
        assert_eq!(right(filter), Expr::Literal(expected), "{filter}");
    }
}

/// The adapter folds a clock call into a literal before any Exasol SQL renders.
#[test]
fn a_clock_function_parses_to_the_call_the_adapter_folds() {
    for (filter, clock) in [
        ("day < current_date", Clock::CurrentDate),
        ("seen < current_timestamp", Clock::CurrentTimestamp),
        ("seen < localtimestamp", Clock::LocalTimestamp),
        ("seen < now()", Clock::CurrentTimestamp),
    ] {
        let Expr::Scalar(call) = right(filter) else {
            panic!("{filter}: the right operand is a call");
        };
        assert!(call.arguments().is_empty(), "{filter}");
        assert_eq!(call.clock(), Some(clock), "{filter}");
    }
}

#[test]
fn each_unsupported_construct_is_refused_by_name() {
    for (filter, named) in cases(
        r#"
        split_part(region, '-', 1) = 'E' => the function split_part
        lower(region, 1) = 'eu' => calls lower with 2 arguments
        -- The pushdown does not translate these Exasol functions, so no row filter reaches them.
        regexp_like(region, 'E.') => the function regexp_like
        seen + INTERVAL '1' SECOND > seen => an interval other than
        day + INTERVAL '1' MONTH = day => an interval other than
        day - INTERVAL '1' YEAR = day => an interval other than
        date_add('second', 1, seen) > seen => the unit 'second' of date_add
        date_add('month', 1, day) > day => the unit 'month' of date_add
        date_add('year', 1, day) > day => the unit 'year' of date_add
        TRY_CAST(id AS varchar) = '1' => TRY_CAST
        CAST(id AS json) IS NULL => a cast to JSON
        CAST(id AS decimal) = 1 => a cast to DECIMAL
        date_add('quarter', 1, day) = day => the unit 'quarter' of date_add
        date_add(region, 1, day) = day => a unit that is no string literal
        day + INTERVAL '1-2' YEAR TO MONTH = day => an interval other than
        day + INTERVAL '1.5' DAY = day => an interval other than
        region = INTERVAL '1' DAY => an interval outside date arithmetic
        seen = TIMESTAMP '2024-01-01 00:00:00 Asia/Tokyo' => a time zone other than UTC or a fixed offset
        day = DATE '2024-13-01' => a date or timestamp literal
        seen = TIMESTAMP '+262142-12-31 23:59:59 -14:00' => a date or timestamp literal
        seen = TIMESTAMP '2024-01-01 23:59:60.5 +01:00' => a date or timestamp literal
        seen = TIMESTAMP '2024-01-01 00:00:00 +14:59' => a time zone other than UTC or a fixed offset
        concat(region) = 'x' => calls concat with 1 arguments
        -- sqlparser falls back to a plain call when its own SUBSTR form does not parse.
        substr(region, 1, 2, 3) = 'EU' => calls substr with 4 arguments
        EXTRACT(WEEK FROM day) = 1 => EXTRACT of a field other than
        region ILIKE 'e%' => ILIKE
        id IN (SELECT 1) => a subquery
        EXISTS (SELECT 1) => a subquery
        t.region = 'EU' => a qualified column name
        active IS TRUE => an expression outside the supported subset
        region = 'EU' garbage => does not parse as one SQL expression
        region = 'EU'; DROP TABLE t => does not parse as one SQL expression
        => does not parse as one SQL expression
        region => a string operand where a boolean is expected
        id = (region = 'EU') => a predicate where a value is expected
        nope = 1 => names no declared column 'nope'
        twin = 'x' => names 'twin', which matches more than one declared column
        payload = 'x' => column 'payload', whose type
        -- A function argument must have the kind Trino takes.
        lower(id) = 'x' => passes lower a numeric argument where a string is expected
        length(day) = 1 => passes length a date or timestamp argument where a string is expected
        abs(region) = 1 => passes abs a string argument where a numeric is expected
        year(region) = 2024 => passes year a string argument where a date or timestamp is expected
        id + region = 1 => passes + a string argument where a numeric is expected
        region LIKE 1 => passes LIKE a numeric argument where a string is expected
        day + 1 = day => passes + a date or timestamp argument where a numeric is expected
        -- The operands of one comparison must share a kind.
        id = 'x' => compares operands that are not all numeric, all string, all boolean, or all date
        region = 1 => compares operands that are not all
        active = 1 => compares operands that are not all
        region IN ('EU', 1) => compares operands that are not all
        id BETWEEN 1 AND 'x' => compares operands that are not all
        id = region => compares operands that are not all
        region = DATE '2024-01-01' => compares operands that are not all
        day = 1 => compares operands that are not all
        CASE WHEN active THEN 1 ELSE 'x' END = 1 => compares operands that are not all
        coalesce(id, 'x') = 1 => compares operands that are not all
        id < current_date => compares operands that are not all
        "#,
    ) {
        let reason = parse(filter).expect_err(filter);
        assert!(reason.contains(named), "{filter}: {reason}");
        assert!(
            filter.is_empty() || !reason.contains(filter),
            "{filter}: a refusal never repeats the whole filter: {reason}"
        );
    }
}

#[test]
fn operands_of_one_kind_or_of_unproven_type_pass_the_type_check() {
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
