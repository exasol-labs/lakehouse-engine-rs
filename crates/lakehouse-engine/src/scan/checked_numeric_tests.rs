use super::*;
use crate::scan::raised_failure::session_raised_failure;
use crate::scan::scan_session_context;
use crate::scan::test_support::invoke_scalar_udf;
use arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array,
};
use arrow::datatypes::{DataType, Float64Type};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;
use datafusion::scalar::ScalarValue;
use vs_expression::CHECKED_FINITE_FN;

/// Asserts observable output only.
fn divide(left: ArrayRef, right: ArrayRef) -> Result<Float64Array, DataFusionError> {
    let rows = left.len();
    let args = vec![ColumnarValue::Array(left), ColumnarValue::Array(right)];
    let evaluated = invoke_scalar_udf(&CheckedFloatDivUdf::new(Arc::default()), args, rows)?;
    let array = evaluated.to_array(rows)?;
    Ok(array.as_primitive::<Float64Type>().clone())
}

fn scan_session() -> SessionContext {
    scan_session_context(SessionConfig::new(), Arc::default())
}

/// The Exasol type an Iceberg `long` maps to, as a pushed `FLOAT_DIV` over integral columns sees it.
fn decimal(values: Vec<Option<i128>>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(20, 0)
            .expect("DECIMAL(20, 0) is inside Arrow's Decimal128 domain"),
    )
}

fn int64(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn float64(values: Vec<Option<f64>>) -> ArrayRef {
    Arc::new(Float64Array::from(values))
}

/// Panics on a returned value, so a silently-returned value fails as loudly as a wrong error.
fn raised(left: ArrayRef, right: ArrayRef) -> DataFusionError {
    match divide(left, right) {
        Err(error) => error,
        Ok(values) => {
            panic!("the checked division must raise rather than return a value, got: {values:?}")
        }
    }
}

/// `Signature::any(2, ..)` rejects other arities at plan time, so only a direct call reaches them.
fn invoke_with_argument_count(arguments: Vec<ArrayRef>) -> Result<ColumnarValue, DataFusionError> {
    let rows = arguments.first().map_or(0, |first| first.len());
    let args = arguments.into_iter().map(ColumnarValue::Array).collect();
    invoke_scalar_udf(&CheckedFloatDivUdf::new(Arc::default()), args, rows)
}

#[test]
fn checked_float_div_divides_every_operand_pairing_as_double() {
    let pairings: Vec<(&str, ArrayRef, ArrayRef)> = vec![
        ("Int64/Int64", int64(vec![Some(7)]), int64(vec![Some(2)])),
        (
            "Int32/Int64",
            Arc::new(Int32Array::from(vec![Some(7)])),
            int64(vec![Some(2)]),
        ),
        (
            "Decimal128/Int64",
            decimal(vec![Some(7)]),
            int64(vec![Some(2)]),
        ),
        (
            "Int64/Decimal128",
            int64(vec![Some(7)]),
            decimal(vec![Some(2)]),
        ),
        (
            "Decimal128/Decimal128",
            decimal(vec![Some(7)]),
            decimal(vec![Some(2)]),
        ),
        (
            "Float32/Float64",
            Arc::new(Float32Array::from(vec![Some(7.0)])),
            float64(vec![Some(2.0)]),
        ),
        (
            "Float64/Float64",
            float64(vec![Some(7.0)]),
            float64(vec![Some(2.0)]),
        ),
    ];

    for (pairing, left, right) in pairings {
        let quotient = divide(left, right)
            .unwrap_or_else(|e| panic!("{pairing}: 7 / 2 must divide cleanly, got: {e}"));
        assert_eq!(
            quotient.data_type(),
            &DataType::Float64,
            "{pairing}: the result column must be Float64"
        );
        assert_eq!(
            quotient.value(0),
            3.5,
            "{pairing}: 7 / 2 must be true float division 3.5, not truncated"
        );
    }
}

#[test]
fn checked_float_div_propagates_null_in_either_operand() {
    let left = float64(vec![None, Some(7.0), None, Some(7.0)]);
    let right = float64(vec![Some(2.0), None, Some(0.0), Some(2.0)]);

    let quotient = divide(left, right).expect("a NULL operand must not raise");

    assert!(quotient.is_null(0), "NULL numerator must yield NULL");
    assert!(quotient.is_null(1), "NULL divisor must yield NULL");
    assert!(
        quotient.is_null(2),
        "a NULL numerator over a zero divisor must yield NULL, not raise"
    );
    assert_eq!(
        quotient.value(3),
        3.5,
        "a fully populated row alongside NULL rows must still divide"
    );
}

#[test]
fn checked_float_div_raises_on_a_zero_divisor() {
    let message = raised(float64(vec![Some(7.0)]), float64(vec![Some(0.0)])).to_string();

    assert!(
        message.contains("division by zero"),
        "a zero divisor must name a division by zero, got: {message}"
    );
    assert!(
        !message.contains("numeric value out of range"),
        "a zero divisor must NOT be reported as an out-of-range value, so the \
         two causes stay distinguishable in a support case, got: {message}"
    );
}

#[test]
fn checked_float_div_raises_on_zero_over_zero() {
    let message = raised(float64(vec![Some(0.0)]), float64(vec![Some(0.0)])).to_string();

    assert!(
        message.contains("division by zero"),
        "0 / 0 must name a division by zero, not an out-of-range value, got: {message}"
    );
}

#[test]
fn checked_float_div_treats_negative_zero_as_zero() {
    let message = raised(float64(vec![Some(7.0)]), float64(vec![Some(-0.0)])).to_string();

    assert!(
        message.contains("division by zero"),
        "a -0.0 divisor must name a division by zero, got: {message}"
    );
}

#[test]
fn checked_float_div_raises_on_an_overflow_to_infinity() {
    let message = raised(float64(vec![Some(1e300)]), float64(vec![Some(1e-300)])).to_string();

    assert!(
        message.contains("numeric value out of range"),
        "an overflow to +Inf from two finite operands must name an \
         out-of-range value, got: {message}"
    );
    assert!(
        !message.contains("division by zero"),
        "an overflow with a non-zero divisor must NOT be reported as a \
         division by zero, got: {message}"
    );
}

/// Scenario: A checked float division raises rather than producing a non-finite value
#[test]
fn checked_float_div_raises_on_a_stored_non_finite_operand() {
    let message = raised(float64(vec![Some(f64::INFINITY)]), float64(vec![Some(2.0)])).to_string();

    assert!(
        message.contains("numeric value out of range"),
        "a stored infinite operand must name an out-of-range value, got: {message}"
    );
}

#[test]
fn checked_float_div_reports_a_stored_non_finite_numerator_over_a_zero_divisor_as_a_zero_divisor() {
    let message = raised(float64(vec![Some(f64::NAN)]), float64(vec![Some(0.0)])).to_string();

    assert!(
        message.contains("division by zero"),
        "a zero divisor must name a division by zero whatever the numerator \
         is, got: {message}"
    );
    assert!(
        !message.contains("numeric value out of range"),
        "a zero divisor must NOT be reported as an out-of-range value, even \
         when the numerator is a stored NaN, got: {message}"
    );
}

#[test]
fn checked_float_div_returns_no_rows_for_an_empty_batch() {
    let quotient = divide(float64(vec![]), float64(vec![])).expect("an empty batch must not raise");

    assert_eq!(quotient.len(), 0, "an empty batch must yield no rows");
    assert_eq!(
        quotient.data_type(),
        &DataType::Float64,
        "an empty result column must still be Float64"
    );
}

#[tokio::test]
async fn checked_float_div_over_two_literals_surfaces_a_division_by_zero_message() {
    let ctx = scan_session();
    let sql = format!("SELECT {CHECKED_FLOAT_DIV_FN}(0, 0) AS quotient");

    // If DataFusion ever const-folds this at plan time, the four planning sites
    // (`raw_scan` ×2, `partial_agg` ×2) bypass `classify_scan_error` and need framing too.
    let planned = ctx
        .sql(&sql)
        .await
        .expect("a two-literal division must still plan: the raise is expected from the stream");
    let error = planned
        .collect()
        .await
        .expect_err("a division over two zero literals must raise");

    let message = error.to_string();
    assert!(
        message.contains("division by zero"),
        "a two-literal division by zero must name a division by zero on the \
         route it leaves the scan, got: {message}"
    );
    assert!(
        find_checked_numeric_error(&error).is_some(),
        "the raised error must stay recognisable by type on the DataFusion \
         error chain, so the classifier never has to match message text, \
         got: {message}"
    );
}

#[tokio::test]
async fn checked_float_div_records_its_failure_on_the_session() {
    let ctx = scan_session();

    assert!(
        session_raised_failure(&ctx).is_none(),
        "a session whose division has not raised must record no failure"
    );

    let sql = format!("SELECT {CHECKED_FLOAT_DIV_FN}(7, 0) AS quotient");
    ctx.sql(&sql)
        .await
        .expect("the statement must plan")
        .collect()
        .await
        .expect_err("a zero divisor must raise");

    assert_eq!(
        session_raised_failure(&ctx),
        Some(
            CheckedNumericError::ZeroDivisor {
                numerator: 7.0,
                divisor: 0.0,
            }
            .to_string()
        ),
        "the session must hold the raised failure"
    );
}

#[tokio::test]
async fn a_successful_checked_division_records_no_session_failure() {
    let ctx = scan_session();

    let sql = format!("SELECT {CHECKED_FLOAT_DIV_FN}(7, 2) AS quotient");
    ctx.sql(&sql)
        .await
        .expect("the statement must plan")
        .collect()
        .await
        .expect("7 / 2 must divide cleanly");

    assert!(
        session_raised_failure(&ctx).is_none(),
        "a division that produced a finite value must record no failure"
    );
}

#[tokio::test]
async fn a_second_session_records_no_failure_from_the_first() {
    let divided = scan_session();
    let untouched = scan_session();

    let sql = format!("SELECT {CHECKED_FLOAT_DIV_FN}(7, 0) AS quotient");
    divided
        .sql(&sql)
        .await
        .expect("the statement must plan")
        .collect()
        .await
        .expect_err("a zero divisor must raise");

    assert_eq!(
        session_raised_failure(&divided),
        Some(
            CheckedNumericError::ZeroDivisor {
                numerator: 7.0,
                divisor: 0.0,
            }
            .to_string()
        ),
        "the session whose division raised must hold the failure"
    );
    assert!(
        session_raised_failure(&untouched).is_none(),
        "a second session must record no failure from the first, or one query's \
         division leaks into the next scan on a pooled UDF VM"
    );
}

#[test]
fn checked_float_div_refuses_an_argument_count_other_than_two() {
    let too_few = vec![float64(vec![Some(7.0)])];
    let too_many = vec![
        float64(vec![Some(7.0)]),
        float64(vec![Some(2.0)]),
        float64(vec![Some(1.0)]),
    ];

    for arguments in [too_few, too_many] {
        let count = arguments.len();
        let message = invoke_with_argument_count(arguments)
            .expect_err("an argument count other than two must be refused")
            .to_string();

        assert!(
            message.contains("takes exactly two arguments"),
            "a {count}-argument call must name the arity the function \
             requires, got: {message}"
        );
        assert!(
            message.contains(&format!("got {count}")),
            "a {count}-argument call must name the count it was given, so the \
             caller can see what it passed, got: {message}"
        );
    }
}

fn checked_finite(value: ArrayRef) -> Result<ArrayRef, DataFusionError> {
    let rows = value.len();
    let args = vec![
        ColumnarValue::Array(value),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("LN".into()))),
    ];
    invoke_scalar_udf(&CheckedFiniteUdf::new(Arc::default()), args, rows)?.to_array(rows)
}

#[test]
fn checked_finite_returns_finite_values_and_nulls_unchanged() {
    let values = float64(vec![Some(1.5), None, Some(-0.0), Some(f64::MAX)]);
    assert_eq!(
        checked_finite(values.clone()).unwrap().as_ref(),
        values.as_ref()
    );
}

#[test]
fn checked_finite_raises_on_every_non_finite_value() {
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let error = checked_finite(float64(vec![Some(1.0), Some(value)]))
            .expect_err("a non-finite result must raise");
        let message = error.to_string();
        assert!(
            message.contains("numeric value out of range") && message.contains("LN"),
            "the message must name the range and the function, got: {message}"
        );
        assert!(
            find_checked_numeric_error(&error).is_some(),
            "the raised error must stay recognisable by type, got: {message}"
        );
    }
    let float32: ArrayRef = Arc::new(Float32Array::from(vec![f32::NAN]));
    assert!(checked_finite(float32).is_err(), "a Float32 NaN must raise");
}

#[test]
fn checked_finite_refuses_an_argument_count_other_than_two() {
    for arguments in [
        vec![float64(vec![Some(1.0)])],
        vec![float64(vec![Some(1.0)]); 3],
    ] {
        let count = arguments.len();
        let args = arguments.into_iter().map(ColumnarValue::Array).collect();
        let message = invoke_scalar_udf(&CheckedFiniteUdf::new(Arc::default()), args, 1)
            .expect_err("an argument count other than two must be refused")
            .to_string();
        assert!(
            message.contains("takes exactly two arguments"),
            "a {count}-argument call must name the arity, got: {message}"
        );
    }
}

#[test]
fn checked_finite_passes_an_exact_numeric_value_through() {
    let values = decimal(vec![Some(150), None]);
    assert_eq!(
        checked_finite(values.clone()).unwrap().as_ref(),
        values.as_ref()
    );
}

#[tokio::test]
async fn checked_finite_records_its_failure_on_the_session() {
    let ctx = scan_session();
    let sql = format!(
        "SELECT {CHECKED_FINITE_FN}(ln(x), 'LN') AS l FROM (VALUES (CAST(-1.0 AS DOUBLE))) AS t(x)"
    );
    let error = ctx
        .sql(&sql)
        .await
        .expect("the statement must plan")
        .collect()
        .await
        .expect_err("LN of a negative number must raise");
    assert!(find_checked_numeric_error(&error).is_some(), "{error}");
    assert!(
        session_raised_failure(&ctx).is_some_and(|failure| failure.contains("LN")),
        "the session must hold the raised failure"
    );
}
