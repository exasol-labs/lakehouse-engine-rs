use serde_json::json;

use super::*;

fn allowed(columns: &[(&str, &str)], rows: Vec<Vec<Value>>) -> Outcome {
    Outcome::Allowed {
        columns: columns
            .iter()
            .map(|(name, type_name)| Column {
                name: name.to_string(),
                type_name: type_name.to_string(),
            })
            .collect(),
        rows,
    }
}

fn refused() -> Outcome {
    Outcome::Refused("denied".to_string())
}

fn id_column_trino(rows: Vec<Vec<Value>>) -> Outcome {
    allowed(&[("id", "bigint")], rows)
}

fn id_column_engine(rows: Vec<Vec<Value>>) -> Outcome {
    allowed(&[("ID", "DECIMAL(20,0)")], rows)
}

#[test]
fn compare_reports_refused_against_allowed() {
    let allowed = || id_column_trino(vec![vec![json!(1)]]);
    let cases = [
        (
            "Trino refuses, engine allows",
            refused(),
            id_column_engine(vec![vec![json!(1)]]),
            vec![Difference::Decision {
                trino: Decision::Refused,
                engine: Decision::Allowed,
            }],
        ),
        (
            "Trino allows, engine refuses",
            allowed(),
            refused(),
            vec![Difference::Decision {
                trino: Decision::Allowed,
                engine: Decision::Refused,
            }],
        ),
        (
            "both refuse, whatever the message",
            refused(),
            Outcome::Refused("other".into()),
            vec![],
        ),
    ];
    for (case, trino, engine, expected) in cases {
        assert_eq!(
            compare(&trino, &engine, Order::Unordered),
            expected,
            "{case}"
        );
    }
}

#[test]
fn compare_reports_column_differences() {
    let row = || vec![vec![json!(1), json!("a")]];
    let trino = allowed(&[("id", "bigint"), ("name", "varchar")], row());
    let cases = [
        (
            "names differ only in case",
            allowed(
                &[("ID", "DECIMAL(20,0)"), ("NAME", "VARCHAR(2000000)")],
                row(),
            ),
            vec![],
        ),
        (
            "a name differs",
            allowed(
                &[("ID", "DECIMAL(20,0)"), ("LABEL", "VARCHAR(2000000)")],
                row(),
            ),
            vec![Difference::ColumnNames {
                trino: vec!["id".into(), "name".into()],
                engine: vec!["id".into(), "label".into()],
            }],
        ),
        (
            "a type differs",
            allowed(&[("ID", "DECIMAL(20,0)"), ("NAME", "VARCHAR(100)")], row()),
            vec![Difference::ColumnTypes {
                trino: vec!["DECIMAL(20,0)".into(), "VARCHAR(2000000)".into()],
                engine: vec!["DECIMAL(20,0)".into(), "VARCHAR(100)".into()],
            }],
        ),
    ];
    for (case, engine, expected) in cases {
        assert_eq!(
            compare(&trino, &engine, Order::Unordered),
            expected,
            "{case}"
        );
    }
}

#[test]
fn compare_rows() {
    let columns_trino = [
        ("id", "bigint"),
        ("amount", "decimal(10,2)"),
        ("name", "varchar"),
    ];
    let columns_engine = [
        ("ID", "DECIMAL(20,0)"),
        ("AMOUNT", "DECIMAL(10,2)"),
        ("NAME", "VARCHAR(2000000)"),
    ];
    let r = |id: Value, amount: Value, name: Value| vec![id, amount, name];
    let a = || r(json!(1), json!("10.50"), json!("a"));
    let b = || r(json!(2), json!("-3.25"), Value::Null);
    let cases = [
        (
            "unordered: same multiset in another order",
            Order::Unordered,
            vec![a(), b()],
            vec![
                r(json!("2"), json!(-3.25), Value::Null),
                r(json!("1"), json!(10.5), json!("a")),
            ],
            true,
        ),
        (
            "ordered: same rows in another order",
            Order::Ordered,
            vec![a(), b()],
            vec![b(), a()],
            false,
        ),
        (
            "ordered: same rows in the same order",
            Order::Ordered,
            vec![a(), b()],
            vec![a(), b()],
            true,
        ),
        (
            "decimal compares by value",
            Order::Unordered,
            vec![a()],
            vec![r(json!(1), json!("10.5000"), json!("a"))],
            true,
        ),
        (
            "decimal of another value",
            Order::Unordered,
            vec![a()],
            vec![r(json!(1), json!("10.51"), json!("a"))],
            false,
        ),
        (
            "bigint against DECIMAL(20,0) compares by integer value",
            Order::Unordered,
            vec![a()],
            vec![r(json!("01"), json!("10.50"), json!("a"))],
            true,
        ),
        (
            "strings compare exactly",
            Order::Unordered,
            vec![a()],
            vec![r(json!(1), json!("10.50"), json!("A"))],
            false,
        ),
        (
            "NULL equals NULL",
            Order::Unordered,
            vec![b()],
            vec![b()],
            true,
        ),
        (
            "NULL does not equal the empty string",
            Order::Unordered,
            vec![b()],
            vec![r(json!(2), json!("-3.25"), json!(""))],
            false,
        ),
        (
            "NULL does not equal the text NULL",
            Order::Unordered,
            vec![b()],
            vec![r(json!(2), json!("-3.25"), json!("NULL"))],
            false,
        ),
        (
            "multiplicity counts",
            Order::Unordered,
            vec![a(), a(), b()],
            vec![a(), b(), b()],
            false,
        ),
        (
            "negative zero equals zero",
            Order::Unordered,
            vec![r(json!(1), json!("-0.00"), json!("a"))],
            vec![r(json!(1), json!("0"), json!("a"))],
            true,
        ),
        (
            "a missing row",
            Order::Unordered,
            vec![a(), b()],
            vec![a()],
            false,
        ),
    ];
    for (case, order, trino_rows, engine_rows, equal) in cases {
        let trino = allowed(&columns_trino, trino_rows);
        let engine = allowed(&columns_engine, engine_rows);
        let differences = compare(&trino, &engine, order);
        if equal {
            assert_eq!(differences, vec![], "{case}");
        } else {
            assert!(
                matches!(differences.as_slice(), [Difference::Rows { .. }]),
                "{case}: expected one row difference, got {differences:?}"
            );
        }
    }
}

#[test]
#[should_panic(expected = "is not a plain decimal number")]
fn compare_fails_on_a_number_in_exponent_form() {
    let trino = id_column_trino(vec![vec![json!("1e3")]]);
    let engine = id_column_engine(vec![vec![json!("1e3")]]);
    compare(&trino, &engine, Order::Unordered);
}

#[test]
#[should_panic(expected = "double")]
fn compare_fails_on_an_unlisted_type() {
    let trino = allowed(&[("score", "double")], vec![vec![json!(1.5)]]);
    let engine = allowed(&[("SCORE", "DOUBLE")], vec![vec![json!(1.5)]]);
    compare(&trino, &engine, Order::Unordered);
}
