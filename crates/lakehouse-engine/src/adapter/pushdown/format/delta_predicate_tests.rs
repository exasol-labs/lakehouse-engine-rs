use super::*;
use crate::adapter::pushdown::format::literal::exact_literal;
use crate::adapter::pushdown::test_support::{
    and, ast, binary_lit, bool_lit, by_name, col, date_lit, in_list, is_not_null, is_null, like,
    not, num_lit, or, predicate_equal, str_lit, timestamp_lit,
};
use delta_kernel::schema::{PrimitiveType, StructField, StructType};
use serde_json::{Value as Json, json};
use vs_expression::{CompareOp, Expr};

/// `literal` converted as the parse converts it for a column of `primitive`, then made a scalar.
fn literal_to_scalar(literal: &Json, primitive: &PrimitiveType) -> Option<Scalar> {
    scalar(&exact_literal(&ast(literal), &arrow_type(primitive)?)?)
}

fn test_schema() -> StructType {
    StructType::try_new([StructField::not_null(
        "id",
        DataType::Primitive(PrimitiveType::Integer),
    )])
    .expect("schema with one integer field must build")
}

/// `node` translated against [`test_schema`].
fn translate(node: &Json) -> Option<Predicate> {
    to_delta_predicate(&ast(node), &by_name(&test_schema()))
}

/// Scenario: A literal is typed from the column's Delta type or its node is dropped
#[test]
fn every_comparison_translates_and_flips_to_its_mirror_with_the_column_on_the_right() {
    let column = || Expression::column(["id"]);
    let five = || Expression::literal(5i32);

    let cases = [
        (
            "predicate_equal",
            Predicate::eq(column(), five()),
            Predicate::eq(column(), five()),
        ),
        (
            "predicate_less",
            Predicate::lt(column(), five()),
            Predicate::gt(column(), five()),
        ),
        (
            "predicate_lessequal",
            Predicate::le(column(), five()),
            Predicate::ge(column(), five()),
        ),
        (
            "predicate_greater",
            Predicate::gt(column(), five()),
            Predicate::lt(column(), five()),
        ),
        (
            "predicate_greaterequal",
            Predicate::ge(column(), five()),
            Predicate::le(column(), five()),
        ),
        (
            "predicate_notequal",
            Predicate::ne(column(), five()),
            Predicate::ne(column(), five()),
        ),
    ];

    for (kind, column_left, column_right) in cases {
        let left = json!({"type": kind, "left": col("ID"), "right": num_lit(5)});
        let right = json!({"type": kind, "left": num_lit(5), "right": col("ID")});

        assert_eq!(
            translate(&left),
            Some(column_left),
            "{kind} with the column on the left"
        );
        assert_eq!(
            translate(&right),
            Some(column_right),
            "{kind} with the column on the right"
        );
    }
}

#[test]
fn null_tests_and_junctions_lower_to_their_kernel_predicates() {
    let id = || Expression::column(["id"]);
    let id_is = |value: i32| Predicate::eq(id(), Expression::literal(value));
    let cases = [
        (is_null(col("ID")), Predicate::is_null(id())),
        (is_not_null(col("ID")), Predicate::is_not_null(id())),
        (
            and([
                predicate_equal(col("ID"), num_lit(5)),
                predicate_equal(col("ID"), num_lit(7)),
            ]),
            Predicate::and(id_is(5), id_is(7)),
        ),
        (
            or([
                predicate_equal(col("ID"), num_lit(5)),
                predicate_equal(col("ID"), num_lit(7)),
            ]),
            Predicate::or(id_is(5), id_is(7)),
        ),
        (
            not(predicate_equal(col("ID"), num_lit(5))),
            Predicate::not(id_is(5)),
        ),
    ];
    for (node, expected) in cases {
        assert_eq!(translate(&node), Some(expected), "{node}");
    }
}

fn schema_with_struct_field() -> StructType {
    StructType::try_new([
        StructField::not_null("id", DataType::Primitive(PrimitiveType::Integer)),
        StructField::not_null(
            "nested",
            DataType::Struct(Box::new(
                StructType::try_new([StructField::not_null(
                    "inner",
                    DataType::Primitive(PrimitiveType::Integer),
                )])
                .expect("inner schema must build"),
            )),
        ),
    ])
    .expect("schema with a struct field must build")
}

#[test]
fn resolve_column_matches_case_insensitively() {
    let schema = test_schema();

    let resolved = resolve_column("ID", &by_name(&schema)).expect("existing column must resolve");

    assert_eq!(resolved, ("id", &PrimitiveType::Integer));
}

/// Scenario: A literal is typed from the column's Delta type or its node is dropped
#[test]
fn resolve_column_returns_none_for_unknown_column() {
    let schema = test_schema();

    assert_eq!(resolve_column("MISSING", &by_name(&schema)), None);
}

/// Scenario: A literal is typed from the column's Delta type or its node is dropped
#[test]
fn resolve_column_returns_none_for_non_primitive_column() {
    let schema = schema_with_struct_field();

    assert_eq!(resolve_column("NESTED", &by_name(&schema)), None);
}

/// Scenario: A literal is typed from the column's Delta type or its node is dropped
#[test]
fn a_literal_becomes_the_scalar_of_its_columns_kernel_type() {
    let decimal = DecimalType::try_new(10, 2).expect("decimal(10,2)");
    let cases = [
        (
            bool_lit(true),
            PrimitiveType::Boolean,
            Scalar::Boolean(true),
        ),
        (num_lit(7), PrimitiveType::Byte, Scalar::Byte(7)),
        (num_lit(300), PrimitiveType::Short, Scalar::Short(300)),
        (num_lit(5), PrimitiveType::Integer, Scalar::Integer(5)),
        (
            num_lit("9007199254740993"),
            PrimitiveType::Long,
            Scalar::Long(9_007_199_254_740_993),
        ),
        (num_lit("1.5"), PrimitiveType::Float, Scalar::Float(1.5)),
        (num_lit("1.5"), PrimitiveType::Double, Scalar::Double(1.5)),
        (
            num_lit("5.25"),
            PrimitiveType::Decimal(decimal),
            Scalar::Decimal(DecimalData::try_new(525, decimal).expect("5.25")),
        ),
        (
            str_lit("abc"),
            PrimitiveType::String,
            Scalar::String("abc".into()),
        ),
        (
            date_lit("2024-01-15"),
            PrimitiveType::Date,
            Scalar::Date(19_737),
        ),
        (
            timestamp_lit("2024-01-15 10:30:00"),
            PrimitiveType::Timestamp,
            Scalar::Timestamp(1_705_314_600_000_000),
        ),
        (
            timestamp_lit("2024-01-15 10:30:00"),
            PrimitiveType::TimestampNtz,
            Scalar::TimestampNtz(1_705_314_600_000_000),
        ),
    ];
    for (literal, primitive, scalar) in cases {
        assert_eq!(
            literal_to_scalar(&literal, &primitive),
            Some(scalar),
            "{literal}"
        );
    }
}

/// Scenario: An IN list prunes as an OR-chain of equalities and never as an empty junction
#[test]
fn in_list_translates_to_an_or_chain_of_equalities() {
    let node = in_list(col("ID"), [num_lit(1), num_lit(2), num_lit(3)]);
    let pred = translate(&node).expect("an IN list of translatable literals must translate");

    let expected = Predicate::or_from([
        Predicate::eq(Expression::column(["id"]), Expression::literal(1i32)),
        Predicate::eq(Expression::column(["id"]), Expression::literal(2i32)),
        Predicate::eq(Expression::column(["id"]), Expression::literal(3i32)),
    ]);
    assert_eq!(pred, expected);
}

/// Scenario: An IN list prunes as an OR-chain of equalities and never as an empty junction
#[test]
fn an_in_list_with_an_element_that_does_not_convert_yields_no_predicate() {
    let node = in_list(col("ID"), [num_lit(1), str_lit("one")]);

    assert_eq!(translate(&node), None);
}

#[test]
fn a_filter_column_is_emitted_under_its_paired_fields_current_name() {
    let renamed = StructField::nullable("b", DataType::Primitive(PrimitiveType::Integer));
    let columns = [("a", &renamed)];
    let on_a = predicate_equal(col("A"), num_lit(7));
    let on_b = predicate_equal(col("B"), num_lit(7));

    assert_eq!(
        to_delta_predicate(&ast(&on_a), &columns),
        Some(Predicate::eq(
            Expression::column(["b"]),
            Expression::literal(7i32)
        )),
        "the declared column binds to the field it is paired with, under that field's name"
    );
    assert_eq!(
        to_delta_predicate(&ast(&on_b), &columns),
        None,
        "a column no declared pair names constrains nothing"
    );
}

/// Scenario: A hex-literal filter on a binary column prunes files at plan time
#[test]
fn a_binary_literal_prunes_a_binary_column_by_its_bytes() {
    let schema = StructType::try_new([StructField::nullable(
        "b",
        DataType::Primitive(PrimitiveType::Binary),
    )])
    .expect("schema with one binary field must build");
    let equal_to = |literal: Json| predicate_equal(col("B"), literal);

    assert_eq!(
        to_delta_predicate(
            &Expr::compare(CompareOp::Equal, ast(&col("B")), binary_lit("00abff")),
            &by_name(&schema)
        ),
        Some(Predicate::eq(
            Expression::column(["b"]),
            Expression::literal(Scalar::Binary(vec![0x00, 0xab, 0xff]))
        ))
    );
    assert_eq!(
        to_delta_predicate(&ast(&equal_to(str_lit("00abff"))), &by_name(&schema)),
        None,
        "only the retyped literal names bytes"
    );
}

fn translate_on_text(node: &Json) -> Option<Predicate> {
    let schema = StructType::try_new([StructField::nullable(
        "s",
        DataType::Primitive(PrimitiveType::String),
    )])
    .expect("schema with one string field must build");
    to_delta_predicate(&ast(node), &by_name(&schema))
}

fn on_s(compare: fn(Expression, Expression) -> Predicate, value: &str) -> Predicate {
    compare(
        Expression::column(["s"]),
        Expression::literal(Scalar::String(value.into())),
    )
}

#[test]
fn a_like_prefix_prunes_as_the_range_up_to_its_successor() {
    let range = Predicate::and_from([on_s(Predicate::ge, "ab"), on_s(Predicate::lt, "ac")]);

    assert_eq!(
        translate_on_text(&like(col("S"), "ab%")),
        Some(range.clone())
    );
    assert_eq!(
        translate_on_text(&not(like(col("S"), "ab%"))),
        Some(Predicate::not(range)),
        "a prefix followed by `%` alone is exact, so its negation prunes"
    );
    assert_eq!(
        translate_on_text(&like(col("S"), "abc")),
        Some(on_s(Predicate::eq, "abc"))
    );
    let last = "\u{10FFFF}";
    assert_eq!(
        translate_on_text(&not(like(col("S"), &format!("{last}%")))),
        Some(Predicate::not(on_s(Predicate::ge, last))),
        "a prefix without a successor is the exact lower bound alone"
    );
}

#[test]
fn a_like_with_a_wildcard_after_its_prefix_never_prunes_by_its_negation() {
    let range = Predicate::and_from([on_s(Predicate::ge, "ab"), on_s(Predicate::lt, "ac")]);

    assert_eq!(translate_on_text(&like(col("S"), "ab_d%")), Some(range));
    assert_eq!(translate_on_text(&not(like(col("S"), "ab_d%"))), None);
    assert_eq!(translate_on_text(&like(col("S"), "%ab")), None);
}

#[test]
fn a_prefix_successor_skips_surrogates_and_carries_past_the_last_code_point() {
    assert_eq!(successor("ab"), Some("ac".into()));
    assert_eq!(successor("a\u{D7FF}"), Some("a\u{E000}".into()));
    assert_eq!(successor("a\u{10FFFF}"), Some("b".into()));
    assert_eq!(successor("\u{10FFFF}"), None);
}

/// Delta's per-file statistics carry no NaN count, so a NaN test constrains nothing.
#[test]
fn a_null_test_over_a_floating_point_column_prunes_no_file_of_nans() {
    let schema = StructType::try_new([StructField::nullable(
        "v",
        DataType::Primitive(PrimitiveType::Double),
    )])
    .expect("schema with one double field must build");
    let translate = |node: &Json| to_delta_predicate(&ast(node), &by_name(&schema));
    let v = || Expression::column(["v"]);
    assert_eq!(translate(&is_null(col("V"))), None);
    assert_eq!(translate(&not(is_not_null(col("V")))), None);
    assert_eq!(
        translate(&is_not_null(col("V"))),
        Some(Predicate::is_not_null(v()))
    );
}
