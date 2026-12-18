use super::*;
use crate::{CompareOp, Literal};

fn declared(name: &str, kind: Option<OperandKind>) -> FilterColumn {
    FilterColumn {
        name: name.to_string(),
        column: Column::new(name.to_uppercase()),
        kind,
    }
}

fn columns() -> Vec<FilterColumn> {
    vec![
        declared("id", Some(OperandKind::Numeric)),
        declared("score", Some(OperandKind::Numeric)),
        declared("region", Some(OperandKind::String)),
        declared("active", Some(OperandKind::Boolean)),
        declared("payload", None),
    ]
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
        assert_eq!(
            parse_trino_row_filter(filter, &columns()),
            Ok(expected),
            "{filter}"
        );
    }
}

#[test]
fn an_identifier_resolves_without_regard_to_letter_case_quoted_or_not() {
    let secret = vec![declared("secret", Some(OperandKind::String))];
    let expected = Expr::compare(CompareOp::Equal, col("secret"), string("x"));
    for filter in [
        "secret = 'x'",
        "SECRET = 'x'",
        "\"SECRET\" = 'x'",
        "\"Secret\" = 'x'",
    ] {
        assert_eq!(
            parse_trino_row_filter(filter, &secret),
            Ok(expected.clone()),
            "{filter}"
        );
    }
}

#[test]
fn each_unsupported_construct_is_refused_by_name() {
    for (filter, named) in [
        ("lower(region) = 'eu'", "a function call"),
        ("CAST(id AS VARCHAR) = '1'", "a cast"),
        ("id + 1 = 2", "the operator +"),
        ("region LIKE 'E%'", "LIKE"),
        ("CASE WHEN active THEN TRUE ELSE FALSE END", "CASE"),
        ("id IN (SELECT 1)", "a subquery"),
        ("EXISTS (SELECT 1)", "a subquery"),
        (
            "region = DATE '2024-01-01'",
            "a date, time, or interval literal",
        ),
        (
            "region = INTERVAL '1' DAY",
            "a date, time, or interval literal",
        ),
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
        let reason = parse_trino_row_filter(filter, &columns()).expect_err(filter);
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
    twice.push(declared("Region", Some(OperandKind::String)));
    for (filter, declared, named) in [
        ("nope = 1", columns(), "names no declared column 'nope'"),
        (
            "region = 'EU'",
            twice,
            "names 'region', which matches more than one declared column",
        ),
        ("payload = 'x'", columns(), "column 'payload', whose type"),
    ] {
        let reason = parse_trino_row_filter(filter, &declared).expect_err(filter);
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
    ] {
        let reason = parse_trino_row_filter(filter, &columns()).expect_err(filter);
        assert!(
            reason.contains("operands that are not all numeric, all string, or all boolean"),
            "{filter}: {reason}"
        );
    }
    for filter in [
        "id = score",
        "id IN (1, 2.5, NULL)",
        "region BETWEEN NULL AND 'Z'",
    ] {
        assert!(
            parse_trino_row_filter(filter, &columns()).is_ok(),
            "{filter} compares operands of one kind"
        );
    }
}
