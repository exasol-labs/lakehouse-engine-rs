use super::*;
use crate::scan::raised_failure::session_raised_failure;
use crate::scan::scan_session_context;
use crate::scan::test_support::invoke_scalar_udf;
use arrow::array::{ArrayRef, Decimal128Array, Float32Array, Float64Array};
use datafusion::prelude::SessionConfig;
use datafusion::scalar::ScalarValue;

fn checked_finite(value: ArrayRef) -> Result<ArrayRef, DataFusionError> {
    let rows = value.len();
    let args = vec![
        ColumnarValue::Array(value),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("LN".into()))),
    ];
    invoke_scalar_udf(&CheckedFiniteUdf::new(Arc::default()), args, rows)?.to_array(rows)
}

fn float64(values: Vec<Option<f64>>) -> ArrayRef {
    Arc::new(Float64Array::from(values))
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
            find_checked_finite_error(&error).is_some(),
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
    let values: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(150), None])
            .with_precision_and_scale(20, 0)
            .expect("DECIMAL(20, 0) is inside Arrow's Decimal128 domain"),
    );
    assert_eq!(
        checked_finite(values.clone()).unwrap().as_ref(),
        values.as_ref()
    );
}

#[tokio::test]
async fn checked_finite_records_its_failure_on_the_session() {
    let ctx = scan_session_context(SessionConfig::new(), Arc::default());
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
    assert!(find_checked_finite_error(&error).is_some(), "{error}");
    assert!(
        session_raised_failure(&ctx).is_some_and(|failure| failure.contains("LN")),
        "the session must hold the raised failure"
    );
}
