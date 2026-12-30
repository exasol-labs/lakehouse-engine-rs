use super::*;
use crate::ExasolVersion;
use crate::parse::parse_expression;
use crate::scalar_functions::{SCALAR_FUNCTIONS, ScalarFunction, scalar_function};
use crate::test_support::*;
use serde_json::{Value as Json, json};

/// The scan SQL of `node` over columns of unknown type.
fn render_expression(node: &Json) -> Result<String, UdfError> {
    scan_sql(&parse_expression(node, "expression")?)
}

fn scan_sql(expr: &Expr) -> Result<String, UdfError> {
    ScanTyping::new(&typed_columns::<&str>(&[]), ExasolVersion::Exasol2025)
        .render_expression(expr)
        .map(|fragment| fragment.sql)
}

const CLOCK_FUNCTIONS: [&str; 5] = [
    "CURRENT_DATE",
    "SYSDATE",
    "CURRENT_TIMESTAMP",
    "LOCALTIMESTAMP",
    "SYSTIMESTAMP",
];

/// The error of a call of `name`, which the request parse refuses, so no translator meets it.
fn untranslated(name: &str, arguments: impl IntoIterator<Item = Json>) -> String {
    render_expression(&scalar_fn(name, arguments))
        .unwrap_err()
        .to_string()
}

fn untranslated_error(name: &str) -> String {
    format!(
        "the pushdown request's expression.name names the scalar function {name}, which the \
         adapter does not translate"
    )
}

fn render_expression_exasol(node: &Json) -> String {
    crate::render_expression_exasol(&ast(node)).expect("the Exasol dialect renders the node")
}

fn scan_filter(filter: &Json) -> Result<String, UdfError> {
    ScanTyping::new(&typed_columns::<&str>(&[]), ExasolVersion::Exasol2025)
        .render_filter(&parse_expression(filter, "filter")?)
}

/// Exasol's `CAST("X" AS data_type)` node.
fn cast(data_type: Json) -> Json {
    cast_json(data_type, col("x"))
}

fn microsecond_ts() -> TypedColumns {
    typed_columns(&[("ts", ExasolType::timestamp(6))])
}

/// The scan SQL of `expr` over a TIMESTAMP(6) `ts`, a DATE `d`, a VARCHAR `s`, and the integers
/// `n`, `a`, `b`, `v`, and `x`.
fn typed_scan(expr: &Json) -> Result<String, UdfError> {
    let integer = ExasolType::decimal(18, 0);
    scan_over(
        &[
            ("ts", ExasolType::timestamp(6)),
            ("d", ExasolType::Date),
            ("s", ExasolType::WIDEST_VARCHAR),
            ("n", integer),
            ("a", integer),
            ("b", integer),
            ("v", integer),
            ("x", integer),
        ],
        expr,
    )
}

/// The scan SQL of `expr` over `columns`.
fn scan_over(columns: &[(&str, ExasolType)], expr: &Json) -> Result<String, UdfError> {
    ScanTyping::new(&typed_columns(columns), ExasolVersion::Exasol2025)
        .render_expression(&ast(expr))
        .map(|fragment| fragment.sql)
}

/// [`scan_over`] one VARCHAR column.
fn scan_over_text(column: &str, expr: &Json) -> Result<String, UdfError> {
    scan_over(&[(column, ExasolType::WIDEST_VARCHAR)], expr)
}

/// [`scan_over`] DECIMAL(18,2) columns.
/// The scan SQL of `expr` over `DECIMAL(9,0)` columns, each of which the scan casts to that type
/// as a function argument ([`int`]).
fn scan_over_integers(columns: &[&str], expr: &Json) -> Result<String, UdfError> {
    let columns: Vec<_> = columns
        .iter()
        .map(|column| (*column, ExasolType::decimal(9, 0)))
        .collect();
    scan_over(&columns, expr)
}

/// The scan SQL of an argument of [`scan_over_integers`].
fn int(column: &str) -> String {
    format!(r#"CAST("{column}" AS DECIMAL(9,0))"#)
}

fn scan_over_numbers(columns: &[&str], expr: &Json) -> Result<String, UdfError> {
    let columns: Vec<_> = columns
        .iter()
        .map(|column| (*column, ExasolType::decimal(18, 2)))
        .collect();
    scan_over(&columns, expr)
}

#[test]
fn renders_column_as_quoted_uppercase_ident() {
    let expr = col("region");
    let sql = render_expression(&expr).unwrap();
    assert_eq!(sql, r#""REGION""#);
}

#[test]
fn renders_column_with_embedded_quotes() {
    let expr = col(r#"my"col"#);
    let sql = render_expression(&expr).unwrap();
    assert_eq!(sql, r#""MY""COL""#);
}

#[test]
fn renders_table_qualified_column_when_alias_present() {
    let expr = alias_col("LHS_FACT", "id");
    let sql = render_expression(&expr).unwrap();
    assert_eq!(sql, r#""LHS_FACT"."ID""#);
}

#[test]
fn empty_table_alias_falls_back_to_bare_column() {
    let expr = alias_col("", "id");
    let sql = render_expression(&expr).unwrap();
    assert_eq!(sql, r#""ID""#);
}

#[test]
fn renders_string_literal() {
    let expr = str_lit("hello");
    assert_eq!(render_expression(&expr).unwrap(), "'hello'");
}

#[test]
fn renders_string_literal_with_single_quote_escaped() {
    let expr = str_lit("it's");
    assert_eq!(render_expression(&expr).unwrap(), "'it''s'");
}

#[test]
fn renders_null_literal() {
    let expr = null_lit();
    assert_eq!(render_expression(&expr).unwrap(), "NULL");
}

#[test]
fn renders_bool_literal() {
    let t = bool_lit(true);
    let f = bool_lit(false);
    assert_eq!(render_expression(&t).unwrap(), "TRUE");
    assert_eq!(render_expression(&f).unwrap(), "FALSE");
}

#[test]
fn renders_numeric_literal() {
    let expr = num_lit(42);
    assert_eq!(render_expression(&expr).unwrap(), "42");
}

#[test]
fn renders_date_literal() {
    let expr = date_lit("2024-01-15");
    assert_eq!(render_expression(&expr).unwrap(), "DATE '2024-01-15'");
}

#[test]
fn renders_timestamp_literal() {
    let expr = timestamp_lit("2024-01-15 12:00:00");
    assert_eq!(
        render_expression(&expr).unwrap(),
        "arrow_cast('2024-01-15 12:00:00', 'Timestamp(Microsecond, None)')"
    );
}

#[test]
fn renders_far_future_timestamp_literal() {
    let expr = timestamp_lit("9999-12-31 23:59:59");
    assert_eq!(
        render_expression(&expr).unwrap(),
        "arrow_cast('9999-12-31 23:59:59', 'Timestamp(Microsecond, None)')"
    );
}

#[test]
fn timestamp_literal_with_sub_microsecond_digits_renders_nanoseconds() {
    for (value, unit) in [
        ("2025-06-01 00:00:00.123456789", "Nanosecond"),
        ("2025-06-01 00:00:00.1234567", "Nanosecond"),
        ("2025-06-01 00:00:00.123456000", "Microsecond"),
        ("2025-06-01 00:00:00.123456", "Microsecond"),
    ] {
        let expr = timestamp_lit(value);
        assert_eq!(
            render_expression(&expr).unwrap(),
            format!("arrow_cast('{value}', 'Timestamp({unit}, None)')"),
            "literal {value}"
        );
    }
}

#[test]
fn renders_simple_equality() {
    let expr = predicate_equal(col("id"), num_lit(10));
    assert_eq!(render_expression(&expr).unwrap(), r#"("ID" = 10)"#);
}

#[test]
fn renders_and_predicate() {
    let expr = and([
        compare("predicate_greater", col("age"), num_lit(18)),
        compare("predicate_less", col("age"), num_lit(65)),
    ]);
    let sql = render_expression(&expr).unwrap();
    assert!(sql.contains("AND"), "AND not found in: {sql}");
}

#[test]
fn renders_or_predicate() {
    let expr = or([
        predicate_equal(col("status"), str_lit("A")),
        predicate_equal(col("status"), str_lit("B")),
    ]);
    let sql = scan_over_text("status", &expr).unwrap();
    assert!(sql.contains("OR"), "OR not found in: {sql}");
}

#[test]
fn renders_not_predicate() {
    let expr = not(predicate_equal(col("active"), bool_lit(true)));
    let sql = render_expression(&expr).unwrap();
    assert!(sql.contains("NOT"), "NOT not found in: {sql}");
}

#[test]
fn renders_empty_and_as_true() {
    let expr = and([]);
    assert_eq!(render_expression(&expr).unwrap(), "TRUE");
}

#[test]
fn renders_empty_or_as_false() {
    let expr = or([]);
    assert_eq!(render_expression(&expr).unwrap(), "FALSE");
}

/// A junction of more than 32 terms nests flat groups of 32, so its depth grows by one level
/// per 32-fold growth instead of one level per term.
#[test]
fn a_junction_of_more_than_32_terms_nests_groups_of_32() {
    let equal = |value: usize| format!(r#"("ID" = {value})"#);
    let group = |terms: Vec<String>, op: &str| format!("({})", terms.join(op));
    let groups = |count: usize, op: &str| -> Vec<String> {
        (0..count)
            .map(|first| group((32 * first..32 * first + 32).map(equal).collect(), op))
            .collect()
    };
    let cases = [
        (32, group((0..32).map(equal).collect(), " OR ")),
        (
            33,
            group(vec![groups(1, " OR ").remove(0), equal(32)], " OR "),
        ),
        (
            65,
            group([groups(2, " OR "), vec![equal(64)]].concat(), " OR "),
        ),
        (
            32 * 33,
            group(
                vec![
                    group(groups(32, " OR "), " OR "),
                    groups(33, " OR ").remove(32),
                ],
                " OR ",
            ),
        ),
    ];
    let terms = |count: usize| (0..count).map(|value| predicate_equal(col("id"), num_lit(value)));
    for (count, expected) in cases {
        assert_eq!(
            render_expression(&or(terms(count))).unwrap(),
            expected,
            "{count} terms"
        );
    }
    assert_eq!(
        render_expression(&and(terms(33))).unwrap(),
        group(vec![groups(1, " AND ").remove(0), equal(32)], " AND ")
    );
}

#[test]
fn renders_is_null() {
    let expr = is_null(col("x"));
    assert_eq!(render_expression(&expr).unwrap(), r#"("X" IS NULL)"#);
}

#[test]
fn renders_is_not_null() {
    let expr = is_not_null(col("x"));
    assert_eq!(render_expression(&expr).unwrap(), r#"("X" IS NOT NULL)"#);
}

#[test]
fn renders_in_constlist() {
    let expr = in_list(col("status"), [str_lit("A"), str_lit("B")]);
    let sql = scan_over_text("status", &expr).unwrap();
    assert!(sql.contains("IN"), "IN not found: {sql}");
    assert!(sql.contains("'A'"), "'A' not found: {sql}");
    assert!(sql.contains("'B'"), "'B' not found: {sql}");
}

#[test]
fn renders_empty_in_as_false() {
    let expr = in_list(col("x"), []);
    assert_eq!(render_expression(&expr).unwrap(), "FALSE");
}

#[test]
fn renders_in_constlist_strips_null() {
    let expr = in_list(col("status"), [str_lit("A"), null_lit()]);
    let sql = scan_over_text("status", &expr).unwrap();
    assert!(sql.contains("'A'"), "'A' not found: {sql}");
    assert!(!sql.contains("NULL"), "NULL should not survive: {sql}");
}

#[test]
fn renders_all_null_in_as_false() {
    let expr = in_list(col("x"), [null_lit(), null_lit()]);
    assert_eq!(render_expression(&expr).unwrap(), "FALSE");
}

#[test]
fn renders_not_in_constlist_strips_null() {
    let expr = not(in_list(col("status"), [str_lit("A"), null_lit()]));
    let sql = scan_over_text("status", &expr).unwrap();
    assert_eq!(sql, r#"(NOT (nullif("STATUS", '') IN ('A')))"#);
}

#[test]
fn renders_between() {
    let expr = between(col("age"), num_lit(18), num_lit(65));
    let sql = render_expression(&expr).unwrap();
    assert!(sql.contains("BETWEEN"), "BETWEEN not found: {sql}");
    assert!(sql.contains("18"), "low bound not found: {sql}");
    assert!(sql.contains("65"), "high bound not found: {sql}");
}

#[test]
fn renders_like_without_escape() {
    let expr = like(col("name"), "A%");
    let sql = scan_over_text("name", &expr).unwrap();
    assert!(sql.contains("LIKE"), "LIKE not found: {sql}");
    assert!(!sql.contains("ESCAPE"), "ESCAPE should be absent: {sql}");
}

#[test]
fn renders_like_escape_in_the_exasol_dialect_as_sent() {
    assert_eq!(
        render_expression_exasol(&like_escape(col("name"), "A!%", "!")),
        r#"("NAME" LIKE 'A!%' ESCAPE '!')"#
    );
}

/// DataFusion's LIKE takes only `\` as its escape, so another escape is rewritten to it.
#[test]
fn renders_like_escape_in_the_datafusion_dialect_as_a_backslash_pattern() {
    let cases = [
        ("A!%", "!", r"A\%"),
        ("A!_b%", "!", r"A\_b%"),
        ("xaa", "a", r"x\a"),
        (r"a\b!%", "!", r"a\\b\%"),
        (r"a\%", r"\", r"a\%"),
    ];
    for (pattern, escape, rewritten) in cases {
        assert_eq!(
            scan_over_text("name", &like_escape(col("name"), pattern, escape)).unwrap(),
            format!(r#"(nullif("NAME", '') LIKE '{rewritten}')"#),
            "{pattern} ESCAPE {escape}"
        );
    }
}

#[test]
fn a_like_escape_the_datafusion_dialect_cannot_rewrite_declines() {
    let mut column_pattern = like_escape(col("name"), "A%", "!");
    column_pattern["pattern"] = col("other");
    let cases = [
        like_escape(col("name"), "A!", "!"),
        like_escape(col("name"), "A%", "!!"),
        column_pattern,
    ];
    let text = ExasolType::WIDEST_VARCHAR;
    for like in cases {
        let err = scan_over(&[("name", text), ("other", text)], &like).unwrap_err();
        assert!(err.to_string().contains("LIKE ESCAPE"), "{like}: {err}");
    }
}

#[test]
fn renders_arithmetic_add() {
    let expr = scalar_fn("ADD", [col("a"), num_lit(1)]);
    assert_eq!(
        scan_over_integers(&["a"], &expr).unwrap(),
        format!("({} + 1)", int("A"))
    );
}

#[test]
fn renders_arithmetic_sub() {
    let expr = scalar_fn("SUB", [col("a"), num_lit(1)]);
    assert_eq!(
        scan_over_integers(&["a"], &expr).unwrap(),
        format!("({} - 1)", int("A"))
    );
}

#[test]
fn renders_arithmetic_mul() {
    let expr = scalar_fn("MULT", [col("a"), num_lit(2)]);
    assert_eq!(
        scan_over_integers(&["a"], &expr).unwrap(),
        format!("({} * 2)", int("A"))
    );
}

#[test]
fn legacy_mul_name_is_not_recognized() {
    let expr = scalar_fn("MUL", [col("a"), col("b")]);
    assert!(
        render_expression(&expr).is_err(),
        "the obsolete \"MUL\" node name must not translate; Exasol emits \"MULT\""
    );
}

#[test]
fn renders_two_column_arithmetic_product() {
    let expr = scalar_fn("MULT", [col("l_extendedprice"), col("l_discount")]);
    assert_eq!(
        scan_over_numbers(&["l_extendedprice", "l_discount"], &expr).unwrap(),
        r#"("L_EXTENDEDPRICE" * "L_DISCOUNT")"#
    );
}

#[test]
fn arithmetic_operator_set_matches_advertised_capabilities() {
    let (price, discount) = (int("L_EXTENDEDPRICE"), int("L_DISCOUNT"));
    let arithmetic = [
        ("FN_ADD", "ADD", format!("({price} + {discount})")),
        ("FN_SUB", "SUB", format!("({price} - {discount})")),
        ("FN_MULT", "MULT", format!("({price} * {discount})")),
        (
            "FN_FLOAT_DIV",
            "FLOAT_DIV",
            format!("{CHECKED_FLOAT_DIV_FN}({price}, {discount})"),
        ),
    ];
    for (cap, node, expected) in arithmetic {
        assert_eq!(
            node,
            cap.strip_prefix("FN_").unwrap(),
            "node name must equal capability {cap} minus FN_ prefix"
        );
        let expr = scalar_fn(node, [col("l_extendedprice"), col("l_discount")]);
        assert_eq!(
            scan_over_integers(&["l_extendedprice", "l_discount"], &expr).unwrap(),
            expected,
            "translator must render advertised capability {cap} (node {node})"
        );
    }
}

#[test]
fn float_div_calls_checked_division_for_column_left_operand_and_literal_right_operand() {
    let expr = scalar_fn("FLOAT_DIV", [col("a"), num_lit(3)]);
    assert_eq!(
        scan_over_integers(&["a", "b", "c"], &expr).unwrap(),
        format!("{CHECKED_FLOAT_DIV_FN}({}, 3)", int("A"))
    );
}

#[test]
fn an_argument_cast_to_its_exasol_type_is_not_cast_again() {
    let expr = scalar_fn(
        "FLOAT_DIV",
        [cast_json(json!({"type": "DOUBLE"}), col("a")), col("b")],
    );
    assert_eq!(
        scan_over_integers(&["a", "b"], &expr).unwrap(),
        format!(
            r#"{CHECKED_FLOAT_DIV_FN}(CAST("A" AS DOUBLE), {})"#,
            int("B")
        )
    );
}

#[test]
fn float_div_calls_checked_division_for_column_left_operand_and_column_right_operand() {
    let expr = scalar_fn("FLOAT_DIV", [col("a"), col("b")]);
    assert_eq!(
        scan_over_integers(&["a", "b", "c"], &expr).unwrap(),
        format!("{CHECKED_FLOAT_DIV_FN}({}, {})", int("A"), int("B"))
    );
}

#[test]
fn float_div_calls_checked_division_for_literal_left_operand_and_column_right_operand() {
    let expr = scalar_fn("FLOAT_DIV", [num_lit(10), col("b")]);
    assert_eq!(
        scan_over_integers(&["a", "b", "c"], &expr).unwrap(),
        format!("{CHECKED_FLOAT_DIV_FN}(10, {})", int("B"))
    );
}

#[test]
fn float_div_calls_checked_division_for_literal_left_operand_and_literal_right_operand() {
    let expr = scalar_fn("FLOAT_DIV", [num_lit(10), num_lit(3)]);
    assert_eq!(
        render_expression(&expr).unwrap(),
        format!(r#"{CHECKED_FLOAT_DIV_FN}(10, 3)"#)
    );
}

#[test]
fn float_div_calls_checked_division_for_nested_expression_left_and_column_right() {
    let expr = scalar_fn(
        "FLOAT_DIV",
        [scalar_fn("ADD", [col("a"), col("b")]), col("c")],
    );
    assert_eq!(
        scan_over_integers(&["a", "b", "c"], &expr).unwrap(),
        format!(
            "{CHECKED_FLOAT_DIV_FN}(CAST(({} + {}) AS DECIMAL(10,0)), {})",
            int("A"),
            int("B"),
            int("C")
        )
    );
}

#[test]
fn float_div_calls_checked_division_for_nested_expression_left_and_literal_right() {
    let expr = scalar_fn(
        "FLOAT_DIV",
        [scalar_fn("ADD", [col("a"), col("b")]), num_lit(3)],
    );
    assert_eq!(
        scan_over_integers(&["a", "b", "c"], &expr).unwrap(),
        format!(
            "{CHECKED_FLOAT_DIV_FN}(CAST(({} + {}) AS DECIMAL(10,0)), 3)",
            int("A"),
            int("B")
        )
    );
}

/// A DOUBLE `amount`, whose SUM is a DOUBLE, and a `DECIMAL(9,0)` `c`.
fn amount_and_c() -> [(&'static str, ExasolType); 2] {
    [
        ("amount", ExasolType::DoublePrecision),
        ("c", ExasolType::decimal(9, 0)),
    ]
}

/// The SUM argument of [`amount_and_c`]'s `amount`, its NaN read as NULL.
const SUMMED_AMOUNT: &str = r#"CASE WHEN isnan("AMOUNT") THEN NULL ELSE "AMOUNT" END"#;

#[test]
fn float_div_calls_checked_division_for_aggregate_left_operand_and_column_right_operand() {
    let expr = scalar_fn(
        "FLOAT_DIV",
        [agg_item("SUM", Some("amount"), false), col("c")],
    );
    assert_eq!(
        scan_over(&amount_and_c(), &expr).unwrap(),
        format!(
            "{CHECKED_FLOAT_DIV_FN}(CAST(SUM({SUMMED_AMOUNT}) AS DOUBLE), {})",
            int("C")
        )
    );
}

#[test]
fn float_div_calls_checked_division_for_aggregate_left_operand_and_literal_right_operand() {
    let expr = scalar_fn(
        "FLOAT_DIV",
        [agg_item("SUM", Some("amount"), false), num_lit(2)],
    );
    assert_eq!(
        scan_over(&amount_and_c(), &expr).unwrap(),
        format!("{CHECKED_FLOAT_DIV_FN}(CAST(SUM({SUMMED_AMOUNT}) AS DOUBLE), 2)")
    );
}

#[test]
fn float_div_with_null_left_operand_passes_the_null_literal_to_checked_division() {
    let expr = scalar_fn("FLOAT_DIV", [null_lit(), col("b")]);
    assert_eq!(
        scan_over_integers(&["a", "b", "c"], &expr).unwrap(),
        format!("{CHECKED_FLOAT_DIV_FN}(NULL, {})", int("B"))
    );
}

#[test]
fn float_div_with_null_right_operand_passes_null_to_checked_division() {
    let expr = scalar_fn("FLOAT_DIV", [col("a"), null_lit()]);
    assert_eq!(
        scan_over_integers(&["a", "b", "c"], &expr).unwrap(),
        format!("{CHECKED_FLOAT_DIV_FN}({}, NULL)", int("A"))
    );
}

#[test]
fn float_div_null_over_zero_passes_both_literals_to_checked_division() {
    let expr = scalar_fn("FLOAT_DIV", [null_lit(), num_lit(0)]);
    assert_eq!(
        render_expression(&expr).unwrap(),
        format!(r#"{CHECKED_FLOAT_DIV_FN}(NULL, 0)"#)
    );
}

#[test]
fn renders_arithmetic_neg() {
    let expr = scalar_fn("NEG", [col("a")]);
    assert_eq!(
        scan_over_integers(&["a"], &expr).unwrap(),
        format!("(-{})", int("A"))
    );
}

#[test]
fn neg_composes_with_aggregate_decomposition() {
    let sum_neg = agg_item_expr("SUM", scalar_fn("NEG", [col("col")]), false);
    assert_eq!(
        scan_over_numbers(&["col"], &sum_neg).unwrap(),
        r#"SUM((-"COL"))"#
    );
}

#[test]
fn renders_cast_varchar() {
    let expr = cast(json!({"type": "VARCHAR", "size": 100}));
    assert_eq!(
        scan_over_text("x", &expr).unwrap(),
        r#"CAST(nullif("X", '') AS VARCHAR)"#
    );
}

#[test]
fn renders_cast_decimal() {
    let expr = cast(json!({"type": "DECIMAL", "precision": 10, "scale": 2}));
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"CAST("X" AS DECIMAL(10,2))"#
    );
}

#[test]
fn renders_cast_double() {
    let expr = cast(json!({"type": "DOUBLE"}));
    assert_eq!(render_expression(&expr).unwrap(), r#"CAST("X" AS DOUBLE)"#);
}

#[test]
fn renders_cast_date() {
    let expr = cast(json!({"type": "DATE"}));
    assert_eq!(render_expression(&expr).unwrap(), r#"CAST("X" AS DATE)"#);
}

#[test]
fn renders_cast_char_as_datafusion_varchar() {
    // The scan computes a CHAR only of a NULL, which needs no blank-padding.
    let char3 = json!({"type": "CHAR", "size": 3, "characterSet": "ASCII"});
    assert_eq!(
        render_expression(&cast_json(char3, null_lit())).unwrap(),
        "CAST(NULL AS VARCHAR)"
    );
}

#[test]
fn renders_cast_char_as_exasol_char() {
    let expr = cast(json!({"type": "CHAR", "size": 3, "characterSet": "ASCII"}));
    assert_eq!(
        render_expression_exasol(&expr),
        r#"CAST("X" AS CHAR(3) ASCII)"#
    );
}

#[test]
fn renders_cast_bool_to_varchar_as_plain_cast_in_exasol_dialect() {
    let expr = cast_json(
        json!({"type": "VARCHAR", "size": 10}),
        compare("predicate_greater", col("c_acctbal"), num_lit(0)),
    );
    assert_eq!(
        render_expression_exasol(&expr),
        r#"CAST(("C_ACCTBAL" > 0) AS VARCHAR(10))"#
    );
}

#[test]
fn renders_cast_boolean() {
    let expr = cast(json!({"type": "BOOLEAN"}));
    assert_eq!(render_expression(&expr).unwrap(), r#"CAST("X" AS BOOLEAN)"#);
}

#[test]
fn renders_cast_timestamp_without_local_time_zone() {
    let expr = cast(
        json!({"type": "TIMESTAMP", "withLocalTimeZone": false, "fractionalSecondsPrecision": 3}),
    );
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"CAST("X" AS TIMESTAMP(3))"#
    );
}

#[test]
fn renders_cast_timestamp_precision_per_dialect() {
    for p in 0u64..=9 {
        let expr = cast(json!({"type": "TIMESTAMP", "fractionalSecondsPrecision": p}));
        let expected = if p == 3 {
            r#"CAST("X" AS TIMESTAMP)"#.to_string()
        } else {
            format!(r#"CAST("X" AS TIMESTAMP({p}))"#)
        };
        assert_eq!(
            render_expression_exasol(&expr),
            expected,
            "Exasol dialect must render precision {p} as bare TIMESTAMP at 3, TIMESTAMP({p}) otherwise"
        );
    }

    for p in [0u64, 3, 6, 9] {
        let expr = cast(json!({"type": "TIMESTAMP", "fractionalSecondsPrecision": p}));
        assert_eq!(
            render_expression(&expr).unwrap(),
            format!(r#"CAST("X" AS TIMESTAMP({p}))"#),
            "DataFusion dialect must render TIMESTAMP({p}) verbatim"
        );
    }

    for p in [1u64, 2, 4, 5, 7, 8, 10, 99] {
        let expr = cast(json!({"type": "TIMESTAMP", "fractionalSecondsPrecision": p}));
        assert!(
            render_expression(&expr).is_err(),
            "DataFusion dialect must decline TIMESTAMP({p})"
        );
    }

    for data_type in [
        json!({"type": "TIMESTAMP"}),
        json!({"type": "TIMESTAMP", "withLocalTimeZone": false}),
    ] {
        let expr = cast(data_type.clone());
        assert_eq!(
            render_expression(&expr).unwrap(),
            r#"CAST("X" AS TIMESTAMP(3))"#,
            "DataFusion dialect: absent precision must render millisecond TIMESTAMP(3) for {data_type}"
        );
        assert_eq!(
            render_expression_exasol(&expr),
            r#"CAST("X" AS TIMESTAMP)"#,
            "Exasol dialect: absent precision must render bare TIMESTAMP for {data_type}"
        );
    }
}

#[test]
fn cast_to_unsupported_target_declines() {
    let unsupported = [
        (
            json!({"type": "INTERVAL", "fromTo": "YEAR TO MONTH", "precision": 2}),
            "INTERVAL YEAR(2) TO MONTH",
        ),
        (
            json!({"type": "INTERVAL", "fromTo": "DAY TO SECONDS", "precision": 2, "fraction": 2}),
            "INTERVAL DAY(2) TO SECOND(2)",
        ),
        (json!({"type": "GEOMETRY", "srid": 4326}), "GEOMETRY(4326)"),
        (
            json!({"type": "HASHTYPE", "bytesize": 16}),
            "HASHTYPE(16 BYTE)",
        ),
        (
            json!({"type": "HASHTYPE", "bytesize": 1}),
            "HASHTYPE(1 BYTE)",
        ),
        (
            json!({"type": "TIMESTAMP", "withLocalTimeZone": true, "fractionalSecondsPrecision": 9}),
            "TIMESTAMP(9) WITH LOCAL TIME ZONE",
        ),
        (
            json!({"type": "TIMESTAMP", "withLocalTimeZone": true}),
            "TIMESTAMP WITH LOCAL TIME ZONE",
        ),
    ];
    for (data_type, exasol_target) in unsupported {
        let expr = cast(data_type.clone());
        assert!(
            render_expression(&expr).is_err(),
            "CAST to {data_type} must raise in the DataFusion dialect"
        );
        assert_eq!(
            render_expression_exasol(&expr),
            format!(r#"CAST("X" AS {exasol_target})"#),
            "the Exasol dialect must render CAST to {data_type}"
        );
    }
}

#[test]
fn exasol_dialect_renders_a_varchar_ascii_target() {
    let expr = cast(json!({"type": "VARCHAR", "size": 10, "characterSet": "ASCII"}));
    assert_eq!(
        render_expression_exasol(&expr),
        r#"CAST("X" AS VARCHAR(10) ASCII)"#
    );
}

#[test]
fn a_null_scan_filter_renders_as_false() {
    for filter in [bool_lit(false), null_lit()] {
        assert_eq!(scan_filter(&filter).unwrap(), "FALSE");
    }
}

#[test]
fn conjoined_scan_filters_render_as_their_predicate_and() {
    let conjuncts = [
        predicate_equal(num_lit(1), num_lit(1)),
        predicate_equal(num_lit(2), num_lit(2)),
    ];
    let one_by_one = conjuncts.iter().map(|c| scan_filter(c).unwrap()).collect();
    assert_eq!(
        conjoin_scan_filters(one_by_one),
        scan_filter(&and(conjuncts)).ok()
    );
    assert_eq!(
        conjoin_scan_filters(vec!["NULL".into()]).as_deref(),
        Some("FALSE")
    );
    assert_eq!(conjoin_scan_filters(Vec::new()), None);
}

#[test]
fn renders_timestamp_utc_literal() {
    let expr = lit("literal_timestamp_utc", "2024-03-01 10:00:00");
    let sql = render_expression(&expr).unwrap();
    assert_eq!(
        sql,
        "arrow_cast('2024-03-01 10:00:00+00:00', 'Timestamp(Microsecond, Some(\"UTC\"))')"
    );
}

#[test]
fn renders_timestamp_literals_as_bare_timestamp_in_exasol_dialect() {
    let ts = timestamp_lit("2024-01-15 12:00:00");
    let ts_utc = lit("literal_timestamp_utc", "2024-03-01 10:00:00");

    let ts_exasol = render_expression_exasol(&ts);
    assert_eq!(ts_exasol, "TIMESTAMP '2024-01-15 12:00:00'");
    assert!(
        !ts_exasol.contains("arrow_cast"),
        "Exasol rejects arrow_cast with sqlCode 42000: {ts_exasol}"
    );

    assert_eq!(
        render_expression_exasol(&timestamp_lit("2024-01-15 12:00:00' OR '1'='1")),
        "TIMESTAMP '2024-01-15 12:00:00'' OR ''1''=''1'"
    );

    assert_eq!(
        render_expression(&ts).unwrap(),
        "arrow_cast('2024-01-15 12:00:00', 'Timestamp(Microsecond, None)')"
    );
    assert_eq!(
        render_expression(&ts_utc).unwrap(),
        "arrow_cast('2024-03-01 10:00:00+00:00', 'Timestamp(Microsecond, Some(\"UTC\"))')"
    );
}

#[test]
fn renders_timestamp_utc_literal_via_convert_tz_in_exasol_dialect() {
    let value = "2024-03-01 10:00:00";
    let ts_utc = lit("literal_timestamp_utc", value);

    let exasol = render_expression_exasol(&ts_utc);
    assert_eq!(
        exasol,
        "CAST(CONVERT_TZ(TIMESTAMP '2024-03-01 10:00:00', 'UTC', SESSIONTIMEZONE) \
         AS TIMESTAMP WITH LOCAL TIME ZONE)"
    );
    assert!(
        !exasol.contains("+00:00"),
        "Exasol rejects an offset in a TIMESTAMP literal with sqlCode 22018: {exasol}"
    );

    assert!(
        render_expression(&ts_utc).unwrap().contains("+00:00"),
        "the DataFusion dialect keeps the offset that types the literal UTC"
    );
}

#[test]
fn literal_timestamputc_wire_name_renders_exasol_only() {
    let value = "2024-03-01 09:00:00";
    let real_wire_name = lit("literal_timestamputc", value);
    assert_eq!(
        render_expression_exasol(&real_wire_name),
        "CAST(CONVERT_TZ(TIMESTAMP '2024-03-01 09:00:00', 'UTC', SESSIONTIMEZONE) \
         AS TIMESTAMP WITH LOCAL TIME ZONE)"
    );

    assert!(render_expression(&real_wire_name).is_err());
}

#[test]
fn tstz_literal_keeps_its_fractional_digits_in_exasol_dialect() {
    let cases = [
        (
            "2024-03-01 09:00:00.245223",
            "TIMESTAMP(6) WITH LOCAL TIME ZONE",
        ),
        (
            "2024-03-01 09:00:00.245223789",
            "TIMESTAMP(9) WITH LOCAL TIME ZONE",
        ),
        (
            "2024-03-01 09:00:00.2452",
            "TIMESTAMP(4) WITH LOCAL TIME ZONE",
        ),
        ("2024-03-01 09:00:00.245", "TIMESTAMP WITH LOCAL TIME ZONE"),
        ("2024-03-01 09:00:00", "TIMESTAMP WITH LOCAL TIME ZONE"),
    ];
    for (value, cast_type) in cases {
        assert_eq!(
            render_expression_exasol(&lit("literal_timestamputc", value)),
            format!("CAST(CONVERT_TZ(TIMESTAMP '{value}', 'UTC', SESSIONTIMEZONE) AS {cast_type})"),
            "{value}"
        );
    }
}

/// The DataFusion `call` of the Exasol function `name`, checked when DataFusion can return a
/// non-finite value for it, and cast to `DECIMAL(1,0)` for `SIGN`.
fn scan_math(name: &str, call: String) -> String {
    let checked = ["LN", "ASIN", "ACOS", "COT", "LOG", "POWER"];
    match name {
        "SIGN" => format!("CAST({call} AS DECIMAL(1,0))"),
        _ if checked.contains(&name) => format!("{CHECKED_FINITE_FN}({call}, '{name}')"),
        _ => call,
    }
}

/// Scenario: Math scalar functions translate to DataFusion math calls
#[test]
fn renders_math_scalar_functions() {
    let cases_1arg = [
        ("ABS", "abs"),
        ("FLOOR", "floor"),
        ("CEIL", "ceil"),
        ("SQRT", "sqrt"),
        ("EXP", "exp"),
        ("LN", "ln"),
        ("SIGN", "signum"),
        ("DEGREES", "degrees"),
        ("RADIANS", "radians"),
        ("SIN", "sin"),
        ("COS", "cos"),
        ("TAN", "tan"),
        ("ASIN", "asin"),
        ("ACOS", "acos"),
        ("ATAN", "atan"),
        ("SINH", "sinh"),
        ("COSH", "cosh"),
        ("TANH", "tanh"),
        ("COT", "cot"),
    ];
    let (x, y) = (int("X"), int("Y"));
    for (exasol, df) in cases_1arg {
        let expr = scalar_fn(exasol, [col("x")]);
        let sql = scan_over_integers(&["x"], &expr).unwrap();
        assert_eq!(
            sql,
            scan_math(exasol, format!("{df}({x})")),
            "failed for {exasol}"
        );
    }

    let expr = scalar_fn("POWER", [col("x"), num_lit(2)]);
    assert_eq!(
        scan_over_integers(&["x"], &expr).unwrap(),
        scan_math("POWER", format!("power({x}, 2)"))
    );

    let expr = scalar_fn("ATAN2", [col("y"), col("x")]);
    assert_eq!(
        scan_over_integers(&["x", "y"], &expr).unwrap(),
        format!("atan2({y}, {x})")
    );

    let expr = scalar_fn("ROUND", [col("v"), num_lit(2)]);
    assert_eq!(
        typed_scan(&expr).unwrap(),
        r#"round(CAST("V" AS DECIMAL(18,0)), 2)"#
    );

    let expr = scalar_fn("TRUNC", [col("v")]);
    assert_eq!(
        typed_scan(&expr).unwrap(),
        r#"trunc(CAST("V" AS DECIMAL(18,0)))"#
    );

    let expr = scalar_fn("ABS", [col("x"), col("y")]);
    assert!(render_expression(&expr).is_err());
}

#[test]
fn renders_mod_as_operator() {
    let expr = scalar_fn("MOD", [col("a"), num_lit(3)]);
    assert_eq!(
        scan_over_integers(&["a"], &expr).unwrap(),
        format!("({} % 3)", int("A"))
    );
}

#[test]
fn renders_mod_as_function_call_in_exasol_dialect() {
    let expr = scalar_fn("MOD", [col("a"), num_lit(3)]);
    assert_eq!(render_expression_exasol(&expr), r#"MOD("A", 3)"#);
    assert_eq!(
        scan_over_integers(&["a"], &expr).unwrap(),
        format!("({} % 3)", int("A"))
    );
}

/// The string functions that take more than one argument: the call, its Exasol-dialect SQL,
/// and its scan SQL.
fn multi_argument_string_calls() -> [(Json, &'static str, &'static str); 6] {
    [
        (
            scalar_fn("REPEAT", [col("s"), num_lit(3)]),
            r#"REPEAT("S", 3)"#,
            r#"nullif(repeat(nullif("S", ''), 3), '')"#,
        ),
        (
            scalar_fn("LPAD", [col("s"), num_lit(3)]),
            r#"LPAD("S", 3)"#,
            r#"nullif(lpad(nullif("S", ''), 3), '')"#,
        ),
        (
            scalar_fn("RPAD", [col("s"), num_lit(3), str_lit("x")]),
            r#"RPAD("S", 3, 'x')"#,
            r#"nullif(rpad(nullif("S", ''), 3, 'x'), '')"#,
        ),
        (
            scalar_fn("LEFT", [col("s"), num_lit(3)]),
            r#"LEFT("S", 3)"#,
            r#"nullif(left(nullif("S", ''), 3), '')"#,
        ),
        (
            scalar_fn("RIGHT", [col("s"), num_lit(3)]),
            r#"RIGHT("S", 3)"#,
            r#"nullif(right(nullif("S", ''), 3), '')"#,
        ),
        (
            scalar_fn("TRANSLATE", [col("s"), str_lit("ab"), str_lit("xy")]),
            r#"TRANSLATE("S", 'ab', 'xy')"#,
            r#"nullif(translate(nullif("S", ''), 'ab', 'xy'), '')"#,
        ),
    ]
}

/// Scenario: String scalar functions translate to DataFusion string calls
#[test]
fn renders_string_scalar_functions() {
    // These four keep a non-empty argument non-empty, so they add no wrapper over a column.
    let kept_non_empty = ["LOWER", "UPPER", "REVERSE", "INITCAP"];
    let text_results = ["TRIM", "LTRIM", "RTRIM"];
    for (expr, _, scan) in multi_argument_string_calls() {
        assert_eq!(typed_scan(&expr).unwrap(), scan, "{expr}");
    }
    for name in text_results {
        let expr = scalar_fn(name, [col("s")]);
        assert_eq!(
            typed_scan(&expr).unwrap(),
            format!(r#"nullif({}(nullif("S", '')), '')"#, name.to_lowercase()),
            "failed for {name}"
        );
    }
    for name in kept_non_empty {
        let expr = scalar_fn(name, [col("s")]);
        assert_eq!(
            typed_scan(&expr).unwrap(),
            format!(r#"{}(nullif("S", ''))"#, name.to_lowercase()),
            "failed for {name}"
        );
    }

    let integer_results = [
        ("ASCII", "ascii"),
        ("LENGTH", "character_length"),
        ("OCTET_LENGTH", "octet_length"),
        ("UNICODE", "ascii"),
    ];
    for (name, call) in integer_results {
        let expr = scalar_fn(name, [col("s")]);
        assert_eq!(
            typed_scan(&expr).unwrap(),
            format!(r#"{call}(nullif("S", ''))"#),
            "failed for {name}"
        );
    }

    for name in ["CHR", "UNICODECHR"] {
        let expr = scalar_fn(name, [col("n")]);
        assert_eq!(
            typed_scan(&expr).unwrap(),
            r#"nullif(chr(CAST("N" AS BIGINT)), '')"#,
            "failed for {name}"
        );
    }

    let expr = scalar_fn("SUBSTR", [col("s"), num_lit(1), num_lit(3)]);
    assert_eq!(
        typed_scan(&expr).unwrap(),
        concat!(
            r#"nullif(substr(nullif("S", ''), CAST(CASE WHEN 1 > 0 THEN 1 WHEN 1 = 0 THEN 1 "#,
            r#"WHEN character_length(nullif("S", '')) + 1 >= 0 "#,
            r#"THEN character_length(nullif("S", '')) + 1 + 1 END AS BIGINT), 3), '')"#
        )
    );

    let expr = scalar_fn("INSTR", [str_lit("hello"), str_lit("ll")]);
    assert_eq!(render_expression(&expr).unwrap(), "strpos('hello', 'll')");

    let expr = scalar_fn("LOCATE", [str_lit("ll"), str_lit("hello")]);
    assert_eq!(render_expression(&expr).unwrap(), "strpos('hello', 'll')");
}

#[test]
fn renders_concat_as_nullif_wrapped_concat_call() {
    let expr = scalar_fn("CONCAT", [col("s"), str_lit("")]);
    assert_eq!(
        typed_scan(&expr).unwrap(),
        r#"nullif(concat(nullif("S", ''), ''), '')"#
    );

    let expr = scalar_fn("CONCAT", [col("s"), str_lit("b"), str_lit("c")]);
    assert_eq!(
        typed_scan(&expr).unwrap(),
        r#"nullif(concat(nullif("S", ''), 'b', 'c'), '')"#
    );
}

#[test]
fn renders_concat_as_chained_pipe_operator_in_exasol_dialect() {
    let expr = scalar_fn("CONCAT", [col("s"), str_lit("")]);
    assert_eq!(render_expression_exasol(&expr), r#"("S" || '')"#);

    let expr = scalar_fn("CONCAT", [col("a"), col("b"), col("c")]);
    assert_eq!(render_expression_exasol(&expr), r#"("A" || "B" || "C")"#);

    let expr = scalar_fn(
        "CONCAT",
        [predicate_equal(col("active"), bool_lit(true)), str_lit("")],
    );
    assert_eq!(
        render_expression_exasol(&expr),
        r#"(("ACTIVE" = TRUE) || '')"#
    );
}

#[test]
fn renders_nested_concat_as_one_flat_call() {
    let expr = scalar_fn(
        "CONCAT",
        [
            scalar_fn("CONCAT", [str_lit("a"), str_lit("b")]),
            str_lit("c"),
        ],
    );
    assert_eq!(
        typed_scan(&expr).unwrap(),
        r#"nullif(concat('a', 'b', 'c'), '')"#
    );
    assert_eq!(render_expression_exasol(&expr), r#"(('a' || 'b') || 'c')"#);
}

#[test]
fn renders_concat_single_argument() {
    let expr = scalar_fn("CONCAT", [col("s")]);
    assert_eq!(
        typed_scan(&expr).unwrap(),
        r#"nullif(concat(nullif("S", '')), '')"#
    );
    assert_eq!(render_expression_exasol(&expr), r#"("S")"#);
}

#[test]
fn renders_case_when() {
    let expr = scalar_fn(
        "CASE",
        [predicate_equal(col("status"), str_lit("A")), num_lit(1)],
    );
    let sql = scan_over_text("status", &expr).unwrap();
    assert_eq!(sql, r#"CASE WHEN (nullif("STATUS", '') = 'A') THEN 1 END"#);

    let expr2 = scalar_fn(
        "CASE",
        [
            predicate_equal(col("x"), num_lit(1)),
            num_lit(10),
            predicate_equal(col("x"), num_lit(2)),
            num_lit(20),
            num_lit(0),
        ],
    );
    let sql2 = render_expression(&expr2).unwrap();
    assert_eq!(
        sql2,
        r#"CASE WHEN ("X" = 1) THEN 10 WHEN ("X" = 2) THEN 20 ELSE 0 END"#
    );

    let expr3 = scalar_fn("CASE", []);
    assert!(render_expression(&expr3).is_err());
}

#[test]
fn renders_greatest_least() {
    let expr = scalar_fn("GREATEST", [col("a"), col("b"), col("c")]);
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"CASE WHEN "A" IS NULL OR "B" IS NULL OR "C" IS NULL THEN NULL ELSE greatest("A", "B", "C") END"#
    );

    let expr2 = scalar_fn("LEAST", [col("x"), num_lit(0)]);
    assert_eq!(
        render_expression(&expr2).unwrap(),
        r#"CASE WHEN "X" IS NULL OR 0 IS NULL THEN NULL ELSE least("X", 0) END"#
    );
}

#[test]
fn renders_greatest_least_single_argument_guard() {
    let greatest = scalar_fn("GREATEST", [col("a")]);
    assert_eq!(
        render_expression(&greatest).unwrap(),
        r#"CASE WHEN "A" IS NULL THEN NULL ELSE greatest("A") END"#
    );

    let least = scalar_fn("LEAST", [col("a")]);
    assert_eq!(
        render_expression(&least).unwrap(),
        r#"CASE WHEN "A" IS NULL THEN NULL ELSE least("A") END"#
    );
}

#[test]
fn renders_greatest_least_with_literal_null_argument() {
    let expr = scalar_fn("LEAST", [col("x"), col("y"), null_lit()]);
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"CASE WHEN "X" IS NULL OR "Y" IS NULL OR NULL IS NULL THEN NULL ELSE least("X", "Y", NULL) END"#
    );
}

#[test]
fn renders_greatest_least_nested_argument_once_referenced_twice() {
    let expr = scalar_fn("GREATEST", [scalar_fn("ABS", [col("y")]), col("z")]);
    let abs = format!("CAST(abs({}) AS DECIMAL(9,0))", int("Y"));
    let z = int("Z");
    assert_eq!(
        scan_over_integers(&["y", "z"], &expr).unwrap(),
        format!("CASE WHEN {abs} IS NULL OR {z} IS NULL THEN NULL ELSE greatest({abs}, {z}) END")
    );
}

#[test]
fn renders_nested_greatest_guard_referencing_the_inner_case_twice() {
    let expr = scalar_fn(
        "GREATEST",
        [scalar_fn("GREATEST", [col("a"), col("b")]), col("c")],
    );
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"CASE WHEN CASE WHEN "A" IS NULL OR "B" IS NULL THEN NULL ELSE greatest("A", "B") END IS NULL OR "C" IS NULL THEN NULL ELSE greatest(CASE WHEN "A" IS NULL OR "B" IS NULL THEN NULL ELSE greatest("A", "B") END, "C") END"#
    );
}

#[test]
fn renders_nullifzero_zeroifnull() {
    let expr = scalar_fn("NULLIFZERO", [col("v")]);
    assert_eq!(render_expression(&expr).unwrap(), r#"nullif("V", 0)"#);

    let expr2 = scalar_fn("ZEROIFNULL", [col("v")]);
    assert_eq!(render_expression(&expr2).unwrap(), r#"coalesce("V", 0)"#);
}

#[test]
fn renders_nullif_of_mod() {
    let expr = scalar_fn(
        "NULLIF",
        [scalar_fn("MOD", [col("id"), num_lit("5")]), num_lit("0")],
    );
    assert_eq!(
        scan_over_integers(&["id"], &expr).unwrap(),
        format!("nullif(CAST(({} % 5) AS DECIMAL(1,0)), 0)", int("ID"))
    );
}

#[test]
fn renders_simple_case_from_nullif_expansion() {
    let mod_node = scalar_fn("MOD", [col("ID"), num_lit("5")]);
    let expr = case_of(mod_node.clone(), [num_lit("0")], [null_lit(), mod_node]);
    let id_mod_5 = format!("({} % 5)", int("ID"));
    assert_eq!(
        scan_over_integers(&["id"], &expr).unwrap(),
        format!("(CASE {id_mod_5} WHEN 0 THEN NULL ELSE {id_mod_5} END)")
    );
}

#[test]
fn renders_searched_case_without_basis() {
    let expr = case_when(
        [compare("predicate_less", col("SCORE"), num_lit("50"))],
        [str_lit("low"), str_lit("high")],
    );
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"(CASE WHEN ("SCORE" < 50) THEN 'low' ELSE 'high' END)"#
    );
}

#[test]
fn renders_case_without_else() {
    let expr = case_of(col("ID"), [num_lit("1")], [str_lit("one")]);
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"(CASE "ID" WHEN 1 THEN 'one' END)"#
    );
}

/// Scenario: EXTRACT translates to the DataFusion date_part call
/// Scenario: SECOND over any other argument, or EXTRACT(SECOND) over a DATE, runs in Exasol
#[test]
fn renders_extract() {
    let expr = extract("YEAR", col("ts"));
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"date_part('YEAR', "TS")"#
    );

    let expr2 = extract("MONTH", col("ts"));
    assert_eq!(
        render_expression(&expr2).unwrap(),
        r#"date_part('MONTH', "TS")"#
    );

    assert!(render_expression(&extract("SECOND", col("ts"))).is_err());
}

/// Scenario: EXTRACT renders Exasol's EXTRACT FROM form in the Exasol dialect
#[test]
fn renders_extract_as_exasol_extract_from_in_exasol_dialect() {
    let expr = extract("DAY", col("ts"));
    assert_eq!(render_expression_exasol(&expr), r#"EXTRACT(DAY FROM "TS")"#);
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"date_part('DAY', "TS")"#
    );
    assert_eq!(
        render_expression_exasol(&extract("SECOND", col("ts"))),
        r#"EXTRACT(SECOND FROM "TS")"#
    );
}

/// Scenario: Field-shortcut date functions translate to date_part of the matching field
/// Scenario: SECOND over any other argument, or EXTRACT(SECOND) over a DATE, runs in Exasol
#[test]
fn renders_year_month_day_extract() {
    let shortcuts = ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE"];
    for field in shortcuts {
        let expr = scalar_fn(field, [col("ts")]);
        let sql = render_expression(&expr).unwrap();
        assert_eq!(
            sql,
            format!(r#"date_part('{field}', "TS")"#),
            "failed for {field}"
        );
    }
    assert!(render_expression(&scalar_fn("SECOND", [col("ts")])).is_err());
}

#[test]
fn renders_date_trunc() {
    let expr = scalar_fn("DATE_TRUNC", [str_lit("hour"), col("ts")]);
    assert_eq!(typed_scan(&expr).unwrap(), r#"date_trunc('hour', "TS")"#);
}

#[test]
fn unfolded_clock_functions_decline() {
    for name in CLOCK_FUNCTIONS {
        let expr = scalar_fn(name, []);
        let err = render_expression(&expr).unwrap_err().to_string();
        assert_eq!(err, format!("unsupported scalar function: {name}"));
    }
}

#[test]
fn renders_to_date_to_timestamp() {
    let expr = scalar_fn("TO_DATE", [col("s")]);
    assert!(
        render_expression(&expr).is_err(),
        "without a format Exasol parses by the session"
    );

    let expr2 = scalar_fn("TO_DATE", [col("s"), str_lit("YYYY-MM-DD")]);
    assert_eq!(
        typed_scan(&expr2).unwrap(),
        r#"to_date(nullif("S", ''), '%Y-%m-%d')"#
    );

    let expr3 = scalar_fn("TO_TIMESTAMP", [col("s")]);
    assert!(render_expression(&expr3).is_err());

    let expr4 = scalar_fn("TO_TIMESTAMP", [col("s"), str_lit("YYYY-MM-DD HH24:MI:SS")]);
    assert_eq!(
        typed_scan(&expr4).unwrap(),
        r#"vs_to_timestamp(nullif("S", ''), '%Y-%m-%d %H:%M:%S', 0)"#
    );
}

#[test]
fn renders_week_as_iso_date_part() {
    let expr = scalar_fn("WEEK", [col("d")]);
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"date_part('week', "D")"#
    );
}

#[test]
fn renders_week_at_year_boundary_dates() {
    // ISO-8601 boundary weeks, verified in DataFusion: 2021-01-01 -> 53, 2020-12-31 -> 53,
    // 2019-12-30 -> 1, 2023-01-01 -> 52.
    let boundary_dates = ["2021-01-01", "2020-12-31", "2019-12-30", "2023-01-01"];
    for date in boundary_dates {
        let expr = scalar_fn("WEEK", [date_lit(date)]);
        assert_eq!(
            render_expression(&expr).unwrap(),
            format!("date_part('week', DATE '{date}')"),
            "failed for boundary date {date}"
        );
    }
}

#[test]
fn week_with_wrong_arity_falls_back() {
    let expr = scalar_fn("WEEK", [col("d"), col("e")]);
    assert!(render_expression(&expr).is_err());
    assert!(render_expression(&expr).is_err());
}

#[test]
fn renders_days_between_as_date_difference() {
    let expr = scalar_fn("DAYS_BETWEEN", [col("a"), col("b")]);
    assert_eq!(
        scan_over(&[("a", ExasolType::Date), ("b", ExasolType::Date)], &expr).unwrap(),
        r#"(CAST("A" AS DATE) - CAST("B" AS DATE))"#
    );
}

#[test]
fn between_fns_reject_wrong_arity() {
    for name in [
        "DAYS_BETWEEN",
        "HOURS_BETWEEN",
        "MINUTES_BETWEEN",
        "SECONDS_BETWEEN",
    ] {
        let one_arg = scalar_fn(name, [col("a")]);
        assert!(
            render_expression(&one_arg).is_err(),
            "{name} 1-arg must raise"
        );

        let three_args = scalar_fn(name, [col("a"), col("b"), col("c")]);
        assert!(
            render_expression(&three_args).is_err(),
            "{name} 3-arg must raise"
        );
    }
}

/// Scenario: A refused argument count declines for DataFusion and renders for Exasol
#[test]
fn second_with_precision_declines_for_datafusion_renders_for_exasol() {
    let expr = scalar_fn("SECOND", [col("ts"), num_lit(3)]);

    assert!(
        render_expression(&expr).is_err(),
        "SECOND(ts, 3) must decline under the DataFusion dialect"
    );
    assert!(
        ScanTyping::new(&microsecond_ts(), ExasolVersion::Exasol2025)
            .render_expression(&ast(&expr))
            .is_err(),
        "SECOND(ts, 3) must decline even where the typed pass knows the argument's precision"
    );
    assert_eq!(render_expression_exasol(&expr), r#"SECOND("TS", 3)"#);
}

#[test]
fn to_char_and_to_number_fall_through_as_unsupported() {
    // DataFusion's `to_char` uses strftime masks, not Exasol format models, and it has no
    // `to_number`.
    let unsupported = ["TO_CHAR", "TO_NUMBER"];
    for name in unsupported {
        let expr = scalar_fn(name, [col("a"), str_lit("999.99")]);
        let err = render_expression(&expr).unwrap_err();
        assert!(
            err.to_string().contains(name),
            "error must name the unsupported function '{name}': {err}"
        );
    }
}

/// Scenario: Regexp scalar functions are deliberately not translated
#[test]
fn regexp_scalar_functions_fail_the_request_parse() {
    // DataFusion's regexp_like matches anywhere in the value, Exasol's PCRE only
    // when the match spans the whole value; `regex` also lacks look-around.
    let unsupported = [
        "REGEXP_LIKE",
        "REGEXP_REPLACE",
        "REGEXP_SUBSTR",
        "REGEXP_INSTR",
        "REGEXP_COUNT",
    ];
    for name in unsupported {
        assert_eq!(
            untranslated(name, [col("s"), str_lit("a+")]),
            untranslated_error(name)
        );
    }
}

#[test]
fn bitwise_operator_functions_fail_the_request_parse() {
    // Exasol's bit functions use an unsigned 64-bit domain: DataFusion's bitwise operators
    // are signed (`>>` sign-extends) and the rest have no builtin (#108).
    let unsupported = [
        "BIT_AND",
        "BIT_OR",
        "BIT_XOR",
        "BIT_NOT",
        "BIT_LSHIFT",
        "BIT_RSHIFT",
        "BIT_LROTATE",
        "BIT_RROTATE",
        "BIT_CHECK",
        "BIT_SET",
        "BIT_TO_NUM",
    ];
    for name in unsupported {
        assert_eq!(
            untranslated(name, [col("a"), col("b")]),
            untranslated_error(name)
        );
    }
}

#[test]
fn undeclared_scalar_function_fails_the_request_parse() {
    // The last row pins the declaration check before the argument-count check.
    let cases = [
        ("SUBSTRING", vec![col("a")]),
        ("SOUNDEX", vec![col("a")]),
        ("SUBSTRING", vec![]),
    ];
    for (name, arguments) in cases {
        assert_eq!(untranslated(name, arguments), untranslated_error(name));
    }
}

/// Scenario: Unsupported date functions fall through as unsupported nodes
#[test]
fn unsupported_date_functions_fail_the_request_parse() {
    let unsupported = [
        "ADD_SECONDS",
        "ADD_MONTHS",
        "ADD_YEARS",
        "MONTHS_BETWEEN",
        "YEARS_BETWEEN",
        "DAYOFWEEK",
        "LAST_DAY",
        "CONVERT_TZ",
        "POSIX_TIME",
    ];
    for name in unsupported {
        assert_eq!(untranslated(name, [col("x")]), untranslated_error(name));
    }
}

#[test]
fn render_expression_renders_aggregate_nodes() {
    let sum = agg_item("SUM", Some("col"), false);
    assert_eq!(scan_over_numbers(&["col"], &sum).unwrap(), r#"SUM("COL")"#);

    let count_star = count_star();
    assert_eq!(render_expression(&count_star).unwrap(), "COUNT(*)");

    let count_distinct = agg_item("COUNT", Some("col"), true);
    assert_eq!(
        scan_over_numbers(&["col"], &count_distinct).unwrap(),
        r#"COUNT(DISTINCT "COL")"#
    );

    let avg = agg_item("AVG", Some("col"), false);
    assert_eq!(scan_over_numbers(&["col"], &avg).unwrap(), r#"AVG("COL")"#);

    let sum_qualified = agg_item_expr("SUM", alias_col("O", "amount"), false);
    assert_eq!(
        scan_over_numbers(&["amount"], &sum_qualified).unwrap(),
        r#"SUM("O"."AMOUNT")"#
    );
}

#[test]
fn render_expression_renders_scalar_wrapping_aggregates() {
    let sum_case = agg_item_expr(
        "SUM",
        case_when(
            [predicate_equal(col("l_returnflag"), str_lit("R"))],
            [num_lit(1), num_lit(0)],
        ),
        false,
    );
    let count_star = count_star();
    let round = scalar_fn(
        "ROUND",
        [
            scalar_fn(
                "FLOAT_DIV",
                [
                    scalar_fn("MULT", [lit("literal_double", "100.0"), sum_case]),
                    count_star,
                ],
            ),
            num_lit(2),
        ],
    );

    let sql = scan_over_text("l_returnflag", &round).expect("scalar-over-aggregate must render");
    assert!(
        sql.contains(r#"SUM((CASE WHEN (nullif("L_RETURNFLAG", '') = 'R') THEN 1 ELSE 0 END))"#),
        "nested SUM(CASE ...) must be spliced verbatim: {sql}"
    );
    assert!(
        sql.contains("COUNT(*)"),
        "nested COUNT(*) must render as the star case: {sql}"
    );
}

#[test]
fn renders_cast_varchar_exasol_dialect_includes_length() {
    let expr = cast(json!({"type": "VARCHAR", "size": 100}));
    assert_eq!(
        render_expression_exasol(&expr),
        r#"CAST("X" AS VARCHAR(100))"#
    );
}

#[test]
fn cast_char_target_diverges_between_dialects() {
    let expr = cast_json(
        json!({"type": "CHAR", "size": 20, "characterSet": "ASCII"}),
        null_lit(),
    );
    assert_eq!(render_expression(&expr).unwrap(), "CAST(NULL AS VARCHAR)");
    assert_eq!(
        render_expression_exasol(&expr),
        "CAST(NULL AS CHAR(20) ASCII)"
    );
}

/// Scenario: A pushdown request with a missing or invalid Exasol type fails the query
#[test]
fn cast_to_an_incomplete_target_is_refused() {
    // exasol_type_tests pins which targets the parser refuses; this pins that CAST reaches it.
    let data_type = json!({"type": "VARCHAR"});
    match render_expression(&cast(data_type.clone())) {
        Err(UdfError::User(message)) => assert!(
            message.contains(&data_type.to_string()),
            "the refusal must name {data_type}: {message}"
        ),
        other => panic!("CAST to {data_type} must be refused: {other:?}"),
    }
}

#[test]
fn renders_math_family_verbatim_in_exasol_dialect() {
    let one_arg = [
        ("ABS", "abs"),
        ("FLOOR", "floor"),
        ("CEIL", "ceil"),
        ("SQRT", "sqrt"),
        ("EXP", "exp"),
        ("LN", "ln"),
        ("SIGN", "signum"),
        ("DEGREES", "degrees"),
        ("RADIANS", "radians"),
        ("SIN", "sin"),
        ("COS", "cos"),
        ("TAN", "tan"),
        ("ASIN", "asin"),
        ("ACOS", "acos"),
        ("ATAN", "atan"),
        ("SINH", "sinh"),
        ("COSH", "cosh"),
        ("TANH", "tanh"),
        ("COT", "cot"),
    ];
    for (exasol_name, df_name) in one_arg {
        let expr = scalar_fn(exasol_name, [col("x")]);
        assert_eq!(
            render_expression_exasol(&expr),
            format!(r#"{exasol_name}("X")"#),
            "the Exasol dialect must render {exasol_name} verbatim"
        );
        assert_eq!(
            scan_over_integers(&["x"], &expr).unwrap(),
            scan_math(exasol_name, format!("{df_name}({})", int("X"))),
            "the DataFusion dialect must stay unchanged for {exasol_name}"
        );
    }

    let value = r#"CAST("V" AS DECIMAL(18,0))"#;
    for (exasol_name, df_name) in [
        ("ROUND", "round"),
        ("TRUNC", "trunc"),
        ("LOG", "log"),
        ("POWER", "power"),
        ("ATAN2", "atan2"),
    ] {
        let expr = scalar_fn(exasol_name, [col("v"), num_lit(2)]);
        assert_eq!(
            render_expression_exasol(&expr),
            format!(r#"{exasol_name}("V", 2)"#),
            "the Exasol dialect must render {exasol_name} verbatim"
        );
        assert_eq!(
            typed_scan(&expr).unwrap(),
            scan_math(exasol_name, format!("{df_name}({value}, 2)")),
            "the DataFusion dialect must stay unchanged for {exasol_name}"
        );
    }
}

#[test]
fn renders_sign_as_native_sign_in_exasol_dialect() {
    let expr = scalar_fn(
        "SIGN",
        [scalar_fn(
            "SUB",
            [
                agg_item("SUM", Some("l_discount"), false),
                lit("literal_double", "0.5"),
            ],
        )],
    );
    let exasol = render_expression_exasol(&expr);
    assert_eq!(exasol, r#"SIGN((SUM("L_DISCOUNT") - 0.5))"#);
    assert!(
        !exasol.contains("signum"),
        "the Exasol dialect must not emit DataFusion's signum: {exasol}"
    );
    assert_eq!(
        scan_over_numbers(&["l_discount"], &expr).unwrap(),
        r#"CAST(signum(CAST((SUM("L_DISCOUNT") - CAST('0.5' AS DOUBLE)) AS DOUBLE)) AS DECIMAL(1,0))"#
    );
}

#[test]
fn renders_string_family_verbatim_in_exasol_dialect() {
    // Each takes the text column `S` or the integer column `N`. The scan reads the column's
    // and a text result's empty string as NULL.
    let text_result = |call: &str| format!("nullif({call}(nullif(\"S\", '')), '')");
    let kept_non_empty = |call: &str| format!("{call}(nullif(\"S\", ''))");
    let integer_result = |call: &str| format!("{call}(nullif(\"S\", ''))");
    let from_code = |call: &str| format!("nullif({call}(CAST(\"N\" AS BIGINT)), '')");
    let one_arg = [
        ("LOWER", "s", kept_non_empty("lower")),
        ("UPPER", "s", kept_non_empty("upper")),
        ("TRIM", "s", text_result("trim")),
        ("LTRIM", "s", text_result("ltrim")),
        ("RTRIM", "s", text_result("rtrim")),
        ("REVERSE", "s", kept_non_empty("reverse")),
        ("ASCII", "s", integer_result("ascii")),
        ("CHR", "n", from_code("chr")),
        ("INITCAP", "s", kept_non_empty("initcap")),
        ("LENGTH", "s", integer_result("character_length")),
        ("OCTET_LENGTH", "s", integer_result("octet_length")),
        ("UNICODE", "s", integer_result("ascii")),
        ("UNICODECHR", "n", from_code("chr")),
    ];
    for (exasol_name, column, scan) in one_arg {
        let expr = scalar_fn(exasol_name, [col(column)]);
        assert_eq!(
            render_expression_exasol(&expr),
            format!(r#"{exasol_name}("{}")"#, column.to_uppercase()),
            "the Exasol dialect must render {exasol_name} verbatim"
        );
        assert_eq!(typed_scan(&expr).unwrap(), scan, "the scan's {exasol_name}");
    }

    for (expr, exasol, _) in multi_argument_string_calls() {
        assert_eq!(render_expression_exasol(&expr), exasol);
    }

    let replace = scalar_fn("REPLACE", [col("s"), str_lit("U")]);
    assert_eq!(render_expression_exasol(&replace), r#"REPLACE("S", 'U')"#);
    assert_eq!(
        typed_scan(&replace).unwrap(),
        r#"nullif(CASE WHEN 'U' IS NULL THEN nullif("S", '') ELSE replace(nullif("S", ''), 'U', coalesce(NULL, '')) END, '')"#
    );

    let substr = scalar_fn("SUBSTR", [col("s"), num_lit(1), num_lit(3)]);
    assert_eq!(render_expression_exasol(&substr), r#"SUBSTR("S", 1, 3)"#);
    assert_eq!(
        typed_scan(&substr).unwrap(),
        concat!(
            r#"nullif(substr(nullif("S", ''), CAST(CASE WHEN 1 > 0 THEN 1 WHEN 1 = 0 THEN 1 "#,
            r#"WHEN character_length(nullif("S", '')) + 1 >= 0 "#,
            r#"THEN character_length(nullif("S", '')) + 1 + 1 END AS BIGINT), 3), '')"#
        )
    );
}

#[test]
fn instr_locate_with_start_arg_render_in_exasol_and_decline_in_datafusion() {
    let instr = scalar_fn("INSTR", [str_lit("hello"), str_lit("l"), num_lit(3)]);
    assert_eq!(render_expression_exasol(&instr), "INSTR('hello', 'l', 3)");
    assert!(render_expression(&instr).is_err());

    let locate = scalar_fn("LOCATE", [str_lit("l"), str_lit("hello"), num_lit(3)]);
    assert_eq!(render_expression_exasol(&locate), "LOCATE('l', 'hello', 3)");
    assert!(render_expression(&locate).is_err());
}

#[test]
fn renders_greatest_least_verbatim_in_exasol_dialect() {
    let greatest = scalar_fn("GREATEST", [col("a"), col("b"), col("c")]);
    assert_eq!(
        render_expression_exasol(&greatest),
        r#"GREATEST("A", "B", "C")"#
    );
    assert_eq!(
        render_expression(&greatest).unwrap(),
        r#"CASE WHEN "A" IS NULL OR "B" IS NULL OR "C" IS NULL THEN NULL ELSE greatest("A", "B", "C") END"#
    );

    let least = scalar_fn("LEAST", [col("x"), num_lit(0)]);
    assert_eq!(render_expression_exasol(&least), r#"LEAST("X", 0)"#);
    assert_eq!(
        render_expression(&least).unwrap(),
        r#"CASE WHEN "X" IS NULL OR 0 IS NULL THEN NULL ELSE least("X", 0) END"#
    );
}

#[test]
fn renders_nullifzero_zeroifnull_verbatim_in_exasol_dialect() {
    let nullifzero = scalar_fn("NULLIFZERO", [col("v")]);
    assert_eq!(render_expression_exasol(&nullifzero), r#"NULLIFZERO("V")"#);
    assert_eq!(render_expression(&nullifzero).unwrap(), r#"nullif("V", 0)"#);

    let zeroifnull = scalar_fn("ZEROIFNULL", [col("v")]);
    assert_eq!(render_expression_exasol(&zeroifnull), r#"ZEROIFNULL("V")"#);
    assert_eq!(
        render_expression(&zeroifnull).unwrap(),
        r#"coalesce("V", 0)"#
    );
}

#[test]
fn renders_nullif_verbatim_in_exasol_dialect() {
    // The verbatim gate renders arguments in its own dialect, so the nested MOD must stay
    // `MOD(a, b)`, not `%`.
    let expr = scalar_fn(
        "NULLIF",
        [scalar_fn("MOD", [col("id"), num_lit("5")]), num_lit("0")],
    );
    assert_eq!(
        render_expression_exasol(&expr),
        r#"NULLIF(MOD("ID", 5), 0)"#
    );
    assert_eq!(
        scan_over_integers(&["id"], &expr).unwrap(),
        format!("nullif(CAST(({} % 5) AS DECIMAL(1,0)), 0)", int("ID"))
    );
}

/// Scenario: Field-shortcut date functions render verbatim in the Exasol dialect
#[test]
fn renders_date_field_shortcuts_verbatim_in_exasol_dialect() {
    for field in ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"] {
        let expr = scalar_fn(field, [col("ts")]);
        assert_eq!(
            render_expression_exasol(&expr),
            format!(r#"{field}("TS")"#),
            "the Exasol dialect must render {field} verbatim"
        );
    }
    for field in ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE"] {
        assert_eq!(
            render_expression(&scalar_fn(field, [col("ts")])).unwrap(),
            format!(r#"date_part('{field}', "TS")"#),
            "the DataFusion dialect must stay unchanged for {field}"
        );
    }
}

#[test]
fn renders_week_as_native_week_in_exasol_dialect() {
    let expr = scalar_fn("WEEK", [col("d")]);
    assert_eq!(render_expression_exasol(&expr), r#"WEEK("D")"#);
    assert_eq!(
        render_expression(&expr).unwrap(),
        r#"date_part('week', "D")"#
    );
}

#[test]
fn renders_date_trunc_verbatim_in_exasol_dialect() {
    let expr = scalar_fn("DATE_TRUNC", [str_lit("hour"), col("ts")]);
    assert_eq!(
        render_expression_exasol(&expr),
        r#"DATE_TRUNC('hour', "TS")"#
    );
    assert_eq!(typed_scan(&expr).unwrap(), r#"date_trunc('hour', "TS")"#);
}

#[test]
fn renders_to_date_to_timestamp_verbatim_in_exasol_dialect() {
    for (exasol_name, df_call) in [
        ("TO_DATE", r#"to_date(nullif("S", ''), '%Y-%m-%d')"#),
        (
            "TO_TIMESTAMP",
            r#"vs_to_timestamp(nullif("S", ''), '%Y-%m-%d', 0)"#,
        ),
    ] {
        let bare = scalar_fn(exasol_name, [col("s")]);
        assert_eq!(
            render_expression_exasol(&bare),
            format!(r#"{exasol_name}("S")"#),
            "the Exasol dialect must render {exasol_name} verbatim"
        );
        assert!(
            render_expression(&bare).is_err(),
            "without a format the DataFusion dialect must decline {exasol_name}"
        );

        let formatted = scalar_fn(exasol_name, [col("s"), str_lit("YYYY-MM-DD")]);
        assert_eq!(
            render_expression_exasol(&formatted),
            format!(r#"{exasol_name}("S", 'YYYY-MM-DD')"#),
            "the Exasol dialect must forward {exasol_name}'s format model verbatim"
        );
        assert_eq!(
            typed_scan(&formatted).unwrap(),
            df_call,
            "the DataFusion dialect must translate the format of {exasol_name}"
        );
    }
}

/// Scenario: A format the translation cannot express declines in the DataFusion dialect
#[test]
fn to_date_to_timestamp_decline_untranslatable_format() {
    let cases = [
        ("TO_DATE", vec![col("s"), col("f")], r#"TO_DATE("S", "F")"#),
        (
            "TO_TIMESTAMP",
            vec![col("s"), null_lit()],
            r#"TO_TIMESTAMP("S", NULL)"#,
        ),
        (
            "TO_DATE",
            vec![col("s"), str_lit("DD-MON-YYYY")],
            r#"TO_DATE("S", 'DD-MON-YYYY')"#,
        ),
        (
            "TO_DATE",
            vec![col("s"), str_lit("YYYY-MM-DD HH24:MI")],
            r#"TO_DATE("S", 'YYYY-MM-DD HH24:MI')"#,
        ),
    ];
    for (name, arguments, exasol_sql) in cases {
        let expr = scalar_fn(name, arguments);
        assert!(render_expression(&expr).is_err(), "{exasol_sql} must err");
        assert_eq!(render_expression_exasol(&expr), exasol_sql);
    }
}

#[test]
fn renders_days_between_verbatim_in_exasol_dialect() {
    let expr = scalar_fn("DAYS_BETWEEN", [col("a"), col("b")]);
    assert_eq!(render_expression_exasol(&expr), r#"DAYS_BETWEEN("A", "B")"#);
    assert_eq!(
        scan_over(&[("a", ExasolType::Date), ("b", ExasolType::Date)], &expr).unwrap(),
        r#"(CAST("A" AS DATE) - CAST("B" AS DATE))"#
    );
}

/// Scenario: Date-difference functions render verbatim in the Exasol dialect
#[test]
fn renders_between_family_verbatim_in_exasol_dialect() {
    for name in ["HOURS_BETWEEN", "MINUTES_BETWEEN", "SECONDS_BETWEEN"] {
        let expr = scalar_fn(name, [col("a"), col("b")]);
        assert_eq!(
            render_expression_exasol(&expr),
            format!(r#"{name}("A", "B")"#),
            "the Exasol dialect must render {name} verbatim"
        );
    }
}

#[test]
fn exasol_dialect_renders_declared_verbatim_surface() {
    struct ScalarFixture {
        name: &'static str,
        node: Json,
        shaped_exasol: Option<&'static str>,
    }

    fn verbatim(name: &'static str, args: Vec<Json>) -> ScalarFixture {
        ScalarFixture {
            name,
            node: scalar_fn(name, args),
            shaped_exasol: None,
        }
    }
    fn shaped(name: &'static str, node: Json, exasol: &'static str) -> ScalarFixture {
        ScalarFixture {
            name,
            node,
            shaped_exasol: Some(exasol),
        }
    }

    let mut fixtures: Vec<ScalarFixture> = Vec::new();

    for name in [
        "ABS", "FLOOR", "CEIL", "SQRT", "EXP", "LN", "SIGN", "DEGREES", "RADIANS", "SIN", "COS",
        "TAN", "ASIN", "ACOS", "ATAN", "SINH", "COSH", "TANH", "COT",
    ] {
        fixtures.push(verbatim(name, vec![col("x")]));
    }
    for name in ["ROUND", "TRUNC", "LOG", "POWER", "ATAN2"] {
        fixtures.push(verbatim(name, vec![col("v"), num_lit(2)]));
    }

    for name in [
        "LOWER",
        "UPPER",
        "TRIM",
        "LTRIM",
        "RTRIM",
        "REVERSE",
        "ASCII",
        "INITCAP",
        "LENGTH",
        "OCTET_LENGTH",
        "UNICODE",
    ] {
        fixtures.push(verbatim(name, vec![col("s")]));
    }
    for name in ["CHR", "UNICODECHR"] {
        fixtures.push(verbatim(name, vec![num_lit(65)]));
    }
    for name in ["SUBSTR", "LEFT", "RIGHT", "REPEAT", "LPAD", "RPAD"] {
        fixtures.push(verbatim(name, vec![col("s"), num_lit(3)]));
    }
    fixtures.push(verbatim("REPLACE", vec![col("s"), str_lit("a")]));
    fixtures.push(verbatim(
        "TRANSLATE",
        vec![col("s"), str_lit("ab"), str_lit("xy")],
    ));
    fixtures.push(verbatim("INSTR", vec![col("s"), str_lit("a")]));
    fixtures.push(verbatim("LOCATE", vec![str_lit("a"), col("s")]));

    for name in ["GREATEST", "LEAST", "NULLIF"] {
        fixtures.push(verbatim(name, vec![col("a"), col("b")]));
    }
    for name in ["NULLIFZERO", "ZEROIFNULL"] {
        fixtures.push(verbatim(name, vec![col("v")]));
    }

    for name in ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "WEEK"] {
        fixtures.push(verbatim(name, vec![col("ts")]));
    }
    fixtures.push(verbatim("DATE_TRUNC", vec![str_lit("month"), col("ts")]));
    fixtures.push(verbatim("TO_DATE", vec![col("s"), str_lit("YYYY-MM-DD")]));
    fixtures.push(verbatim(
        "TO_TIMESTAMP",
        vec![col("s"), str_lit("YYYY-MM-DD HH24:MI:SS")],
    ));

    for name in [
        "DAYS_BETWEEN",
        "HOURS_BETWEEN",
        "MINUTES_BETWEEN",
        "SECONDS_BETWEEN",
    ] {
        fixtures.push(verbatim(name, vec![col("ts"), col("d")]));
    }
    for name in ["DIV", "MOD"] {
        fixtures.push(verbatim(name, vec![col("a"), col("b")]));
    }
    for name in CLOCK_FUNCTIONS {
        fixtures.push(verbatim(name, vec![]));
    }

    for name in ["ADD_DAYS", "ADD_WEEKS", "ADD_HOURS", "ADD_MINUTES"] {
        fixtures.push(verbatim(name, vec![col("d"), col("n")]));
    }

    fixtures.extend([
        shaped(
            "ADD",
            scalar_fn("ADD", vec![col("a"), col("b")]),
            r#"("A" + "B")"#,
        ),
        shaped(
            "SUB",
            scalar_fn("SUB", vec![col("a"), col("b")]),
            r#"("A" - "B")"#,
        ),
        shaped(
            "MULT",
            scalar_fn("MULT", vec![col("a"), col("b")]),
            r#"("A" * "B")"#,
        ),
        shaped(
            "FLOAT_DIV",
            // Float64 holds an integer of at most 15 digits exactly, and `n` has 18.
            scalar_fn(
                "FLOAT_DIV",
                vec![cast_json(json!({"type": "DOUBLE"}), col("a")), col("b")],
            ),
            r#"(CAST("A" AS DOUBLE PRECISION) / "B")"#,
        ),
        shaped("NEG", scalar_fn("NEG", vec![col("a")]), r#"(-"A")"#),
        shaped(
            "CONCAT",
            scalar_fn("CONCAT", vec![col("a"), col("b")]),
            r#"("A" || "B")"#,
        ),
        shaped(
            "CASE",
            scalar_fn(
                "CASE",
                vec![
                    compare("predicate_greater", col("x"), num_lit(0)),
                    num_lit(1),
                    num_lit(0),
                ],
            ),
            r#"CASE WHEN ("X" > 0) THEN 1 ELSE 0 END"#,
        ),
    ]);

    let missing: Vec<&str> = SCALAR_FUNCTIONS
        .iter()
        .map(|f| f.name)
        .filter(|name| !fixtures.iter().any(|f| f.name == *name))
        .collect();
    assert!(
        missing.is_empty(),
        "every name declared in SCALAR_FUNCTIONS needs a sweep fixture; missing: \
         {missing:?}"
    );
    let undeclared: Vec<&str> = fixtures
        .iter()
        .map(|f| f.name)
        .filter(|name| scalar_function(name).is_none())
        .collect();
    assert!(
        undeclared.is_empty(),
        "every sweep fixture must name a declared function; undeclared: {undeclared:?}"
    );
    assert_eq!(
        fixtures.len(),
        SCALAR_FUNCTIONS.len(),
        "the fixture map and the declaration must line up one to one; a duplicated row on \
         either side is the only way both subset checks above can pass at different sizes"
    );

    let mut swept: Vec<String> = Vec::new();

    for ScalarFunction {
        name: declared_name,
        exasol: form,
        ..
    } in SCALAR_FUNCTIONS
    {
        let fixture = fixtures
            .iter()
            .find(|f| f.name == *declared_name)
            .expect("fixture completeness is asserted above");
        let datafusion = typed_scan(&fixture.node);
        if matches!(form, ExasolForm::Folded(_)) {
            let exasol = crate::render_expression_exasol(&ast(&fixture.node));
            assert!(
                datafusion.is_err() && exasol.is_err(),
                "no dialect computes {declared_name}, which the adapter folds into a literal"
            );
            continue;
        }
        if let Err(err) = datafusion {
            panic!(
                "{declared_name} MUST render in the DataFusion dialect; it declined with {err:?}"
            );
        }
        let rendered = render_expression_exasol(&fixture.node);
        match form {
            ExasolForm::Folded(_) => unreachable!("asserted above"),
            ExasolForm::Call => {
                assert!(
                    fixture.shaped_exasol.is_none(),
                    "{declared_name} is declared Call, so its expectation MUST be \
                     derived from the node, never hand-written"
                );
                let node_name = fixture
                    .node
                    .get("name")
                    .and_then(|n| n.as_str())
                    .expect("fixture node carries a name")
                    .to_uppercase();
                let rendered_args: Vec<String> = fixture
                    .node
                    .get("arguments")
                    .and_then(|a| a.as_array())
                    .expect("fixture node carries arguments")
                    .iter()
                    .map(render_expression_exasol)
                    .collect();
                assert_eq!(
                    rendered,
                    format!("{node_name}({})", rendered_args.join(", ")),
                    "the Exasol dialect must re-emit {declared_name} as the call Exasol sent"
                );
            }
            ExasolForm::Infix(_) | ExasolForm::Negation | ExasolForm::InterleavedCase => {
                let expected = fixture.shaped_exasol.unwrap_or_else(|| {
                    panic!(
                        "{declared_name} is no Exasol call, so its fixture MUST declare the \
                         expected Exasol string"
                    )
                });
                assert_eq!(
                    rendered, expected,
                    "{declared_name} is outside the <NAME>(<args>) shape and must render its \
                     own declared form"
                );
            }
        }
        swept.push(rendered);
    }

    let node_type_rows = [
        (
            extract("YEAR", col("ts")),
            r#"EXTRACT(YEAR FROM "TS")"#,
            r#"date_part('YEAR', "TS")"#,
        ),
        (
            cast_json(json!({"type": "VARCHAR", "size": 50}), col("v")),
            r#"CAST("V" AS VARCHAR(50))"#,
            r#"CAST(CAST(CAST("V" AS DECIMAL(38,0)) AS VARCHAR) AS VARCHAR)"#,
        ),
        (
            json!({
                "type": "function_scalar", "name": "CAST",
                "arguments": [col("v")],
                "dataType": {"type": "VARCHAR", "size": 50}
            }),
            r#"CAST("V" AS VARCHAR(50))"#,
            r#"CAST(CAST(CAST("V" AS DECIMAL(38,0)) AS VARCHAR) AS VARCHAR)"#,
        ),
        (
            timestamp_lit("2024-03-01 12:34:56.789"),
            "TIMESTAMP '2024-03-01 12:34:56.789'",
            "arrow_cast('2024-03-01 12:34:56.789', 'Timestamp(Microsecond, None)')",
        ),
        (
            lit("literal_timestamp_utc", "2024-03-01 12:34:56.789"),
            "CAST(CONVERT_TZ(TIMESTAMP '2024-03-01 12:34:56.789', 'UTC', SESSIONTIMEZONE) \
             AS TIMESTAMP WITH LOCAL TIME ZONE)",
            r#"arrow_cast('2024-03-01 12:34:56.789+00:00', 'Timestamp(Microsecond, Some("UTC"))')"#,
        ),
    ];
    for (node, expected_exasol, expected_datafusion) in node_type_rows {
        let node_type = node["type"]
            .as_str()
            .expect("row carries a node type")
            .to_string();
        let rendered = render_expression_exasol(&node);
        assert_eq!(
            rendered, expected_exasol,
            "{node_type} in the Exasol dialect"
        );
        assert_eq!(
            typed_scan(&node).unwrap(),
            expected_datafusion,
            "{node_type} in the DataFusion dialect"
        );
        swept.push(rendered);
    }

    // Case-sensitive on purpose: uppercase names are correct Exasol; only the lowercase
    // DataFusion twins must not appear.
    for rendered in &swept {
        for token in [
            "signum",
            "date_part",
            "strpos",
            "arrow_cast",
            "character_length",
            "octet_length",
            "current_date()",
            "now()",
            "nullif(",
            "coalesce(",
            CHECKED_FLOAT_DIV_FN,
            CHECKED_INT_DIV_FN,
        ] {
            assert!(
                !rendered.contains(token),
                "Exasol-dialect output must not contain the DataFusion-only token `{token}`, \
                 but rendered: {rendered}"
            );
        }
    }
}

#[test]
fn arithmetic_operators_render_identically_in_both_dialects() {
    let binary = [("ADD", "+"), ("SUB", "-"), ("MULT", "*")];
    for (name, op) in binary {
        let expr = scalar_fn(name, [col("a"), num_lit(1)]);
        let expected = format!(r#"("A" {op} 1)"#);
        assert_eq!(
            scan_over_numbers(&["a"], &expr).unwrap(),
            expected,
            "{name} DataFusion dialect"
        );
        assert_eq!(
            render_expression_exasol(&expr),
            expected,
            "{name} Exasol dialect"
        );
    }

    let neg = scalar_fn("NEG", [col("a")]);
    let expected_neg = r#"(-"A")"#;
    assert_eq!(
        scan_over_numbers(&["a"], &neg).unwrap(),
        expected_neg,
        "NEG DataFusion dialect"
    );
    assert_eq!(
        render_expression_exasol(&neg),
        expected_neg,
        "NEG Exasol dialect"
    );
}

#[test]
fn float_div_renders_checked_division_call_only_in_the_datafusion_dialect() {
    let float_div = scalar_fn("FLOAT_DIV", [col("a"), num_lit(3)]);
    assert_eq!(
        scan_over_integers(&["a"], &float_div).unwrap(),
        format!("{CHECKED_FLOAT_DIV_FN}({}, 3)", int("A")),
        "FLOAT_DIV DataFusion dialect"
    );
    assert_eq!(
        render_expression_exasol(&float_div),
        r#"("A" / 3)"#,
        "FLOAT_DIV Exasol dialect"
    );
}

#[test]
fn non_timestamp_literals_render_identically_in_both_dialects() {
    let cases: [(Json, &str); 6] = [
        (null_lit(), "NULL"),
        (bool_lit(true), "TRUE"),
        (bool_lit(false), "FALSE"),
        (str_lit("it's"), "'it''s'"),
        (num_lit(42), "42"),
        (date_lit("2024-01-15"), "DATE '2024-01-15'"),
    ];
    for (node, expected) in cases {
        let node_type = node["type"].as_str().unwrap();
        assert_eq!(
            render_expression(&node).unwrap(),
            expected,
            "{node_type} DataFusion dialect"
        );
        assert_eq!(
            render_expression_exasol(&node),
            expected,
            "{node_type} Exasol dialect"
        );
    }
}

/// Scenario: Literal nodes translate to SQL literal forms
#[test]
fn literal_double_renders_as_a_double_cast_only_in_the_datafusion_dialect() {
    for (value, datafusion, exasol) in [
        (
            json!("1.0000000000000001e+299"),
            "CAST('1.0000000000000001e+299' AS DOUBLE)",
            "1.0000000000000001e+299",
        ),
        (json!("0.5"), "CAST('0.5' AS DOUBLE)", "0.5"),
    ] {
        let node = lit("literal_double", value);
        assert_eq!(render_expression(&node).unwrap(), datafusion);
        assert_eq!(render_expression_exasol(&node), exasol);
    }
}

#[test]
fn a_binary_literal_renders_only_as_hex() {
    let variable = binary_lit("0a1b");
    let fixed = fixed_binary_lit("0a1b", 2);

    assert_eq!(scan_sql(&variable).unwrap(), "X'0a1b'");
    assert_eq!(
        scan_sql(&fixed).unwrap(),
        "arrow_cast(X'0a1b', 'FixedSizeBinary(2)')"
    );
    assert!(scan_sql(&binary_lit("0a'")).is_err());
}

const DATE_ADDITIONS: [(&str, &str); 4] = [
    ("ADD_DAYS", "vs_add_days"),
    ("ADD_WEEKS", "vs_add_weeks"),
    ("ADD_HOURS", "vs_add_hours"),
    ("ADD_MINUTES", "vs_add_minutes"),
];

/// Scenario: ADD_DAYS and ADD_WEEKS over a DATE return a DATE from the scan
/// Scenario: ADD_HOURS and ADD_MINUTES over a DATE return a timestamp from the scan
#[test]
fn date_addition_renders_scan_function_calls() {
    let columns = typed_columns(&[
        ("D", ExasolType::Date),
        ("TS", ExasolType::timestamp(3)),
        ("S", ExasolType::WIDEST_VARCHAR),
    ]);
    for (exasol_name, scan_name) in DATE_ADDITIONS {
        let date_column = scalar_fn(exasol_name, [col("d"), num_lit(2)]);
        assert_eq!(
            ScanTyping::new(&columns, ExasolVersion::Exasol2025)
                .render_expression(&ast(&date_column))
                .unwrap()
                .sql,
            format!("{scan_name}(CAST(\"D\" AS DATE), 2)"),
            "{exasol_name} over a DATE column"
        );
        let timestamp_column = scalar_fn(exasol_name, [col("ts"), num_lit(2)]);
        assert_eq!(
            ScanTyping::new(&columns, ExasolVersion::Exasol2025)
                .render_expression(&ast(&timestamp_column))
                .unwrap()
                .sql,
            format!("{scan_name}(CAST(\"TS\" AS TIMESTAMP(6)), 2)"),
            "{exasol_name} over a TIMESTAMP column"
        );
        let date_literal = scalar_fn(exasol_name, [date_lit("2024-02-28"), num_lit(1)]);
        assert_eq!(
            ScanTyping::new(&columns, ExasolVersion::Exasol2025)
                .render_expression(&ast(&date_literal))
                .unwrap()
                .sql,
            format!("{scan_name}(CAST(DATE '2024-02-28' AS DATE), 1)"),
            "{exasol_name} over a DATE literal"
        );
        let timestamp_literal = scalar_fn(
            exasol_name,
            [timestamp_lit("2024-01-01 00:00:00.5"), num_lit(30)],
        );
        assert_eq!(
            ScanTyping::new(&columns, ExasolVersion::Exasol2025)
                .render_expression(&ast(&timestamp_literal))
                .unwrap()
                .sql,
            format!(
                "{scan_name}(CAST(arrow_cast('2024-01-01 00:00:00.5', 'Timestamp(Microsecond, None)') AS TIMESTAMP(6)), 30)"
            ),
            "{exasol_name} over a TIMESTAMP literal"
        );
        let cast = scalar_fn(
            exasol_name,
            [cast_to(ExasolType::Date, col("ts")), num_lit(1)],
        );
        assert_eq!(
            ScanTyping::new(&columns, ExasolVersion::Exasol2025)
                .render_expression(&ast(&cast))
                .unwrap()
                .sql,
            format!("{scan_name}(CAST(CAST(\"TS\" AS DATE) AS DATE), 1)"),
            "{exasol_name} over a CAST"
        );
    }
    let nested = scalar_fn(
        "ADD_HOURS",
        [scalar_fn("ADD_DAYS", [col("d"), num_lit(1)]), num_lit(2)],
    );
    assert_eq!(
        ScanTyping::new(&columns, ExasolVersion::Exasol2025)
            .render_expression(&ast(&nested))
            .unwrap()
            .sql,
        "vs_add_hours(CAST(vs_add_days(CAST(\"D\" AS DATE), 1) AS DATE), 2)"
    );
    let over_a_timestamp_result = scalar_fn(
        "ADD_DAYS",
        [scalar_fn("ADD_HOURS", [col("d"), num_lit(1)]), num_lit(2)],
    );
    assert_eq!(
        ScanTyping::new(&columns, ExasolVersion::Exasol2025)
            .render_expression(&ast(&over_a_timestamp_result))
            .unwrap()
            .sql,
        "vs_add_days(CAST(vs_add_hours(CAST(\"D\" AS DATE), 1) AS TIMESTAMP(6)), 2)"
    );
}

/// Scenario: The four functions render verbatim in the Exasol dialect
#[test]
fn date_addition_renders_verbatim_in_the_exasol_dialect() {
    for (exasol_name, scan_name) in DATE_ADDITIONS {
        let expr = scalar_fn(exasol_name, [col("d"), col("n")]);
        let sql = render_expression_exasol(&expr);
        assert_eq!(sql, format!("{exasol_name}(\"D\", \"N\")"));
        assert!(!sql.contains(scan_name), "Exasol has no {scan_name}: {sql}");
    }
}

#[test]
fn date_addition_with_one_argument_fails_in_the_datafusion_dialect() {
    for (exasol_name, _) in DATE_ADDITIONS {
        assert!(
            render_expression(&scalar_fn(exasol_name, [col("d")])).is_err(),
            "the DataFusion dialect needs 2 arguments for {exasol_name}"
        );
    }
}
