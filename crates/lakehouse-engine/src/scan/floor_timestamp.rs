//! The scan function a narrowing TIMESTAMP cast floors through first. Arrow narrows a count
//! toward zero, but Exasol floors, which differs for a value before 1970 with dropped digits.

use arrow::array::{ArrayRef, AsArray, Int64Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Int64Type, TimeUnit};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use std::sync::Arc;
use vs_expression::FLOOR_TIMESTAMP_FN;

fn unit_digits(unit: TimeUnit) -> u32 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

/// The unit holding `digits`, or `unit` when it is no finer. The result lands in the coarser
/// unit directly, so a floor near the edge of a finer unit's range never overflows it.
fn result_type(source: &DataType, digits: u32) -> Result<DataType> {
    let DataType::Timestamp(unit, zone) = source else {
        return plan_err!("{FLOOR_TIMESTAMP_FN} takes a TIMESTAMP, got {source}");
    };
    let target = match digits {
        0 => TimeUnit::Second,
        3 => TimeUnit::Millisecond,
        6 => TimeUnit::Microsecond,
        9 => TimeUnit::Nanosecond,
        other => return plan_err!("{FLOOR_TIMESTAMP_FN} keeps 0, 3, 6, or 9 digits, got {other}"),
    };
    let unit = if digits < unit_digits(*unit) {
        target
    } else {
        *unit
    };
    Ok(DataType::Timestamp(unit, zone.clone()))
}

/// `array` floored to `digits` fractional digits of a second, in the unit [`result_type`] names.
pub(crate) fn floor_timestamps(array: &ArrayRef, digits: u32) -> Result<ArrayRef> {
    let result = result_type(array.data_type(), digits)?;
    let (DataType::Timestamp(source, _), DataType::Timestamp(target, _)) =
        (array.data_type(), &result)
    else {
        unreachable!("result_type accepts only a TIMESTAMP")
    };
    let step = 10_i64.pow(unit_digits(*source) - unit_digits(*target));
    if step == 1 {
        return Ok(Arc::clone(array));
    }
    let counts = cast(array, &DataType::Int64)?;
    let floored: Int64Array = counts
        .as_primitive::<Int64Type>()
        .unary(|count| count.div_euclid(step));
    Ok(cast(&floored, &result)?)
}

fn literal_digits(value: Option<&ScalarValue>) -> Result<u32> {
    match value.map(|value| value.cast_to(&DataType::UInt32)) {
        Some(Ok(ScalarValue::UInt32(Some(digits)))) => Ok(digits),
        _ => plan_err!("{FLOOR_TIMESTAMP_FN} takes its fractional digits as an integer literal"),
    }
}

/// Called as `vs_floor_timestamp(timestamp, digits)`, `digits` a constant.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FloorTimestampUdf {
    signature: Signature,
}

impl ScalarUDFImpl for FloorTimestampUdf {
    fn name(&self) -> &str {
        FLOOR_TIMESTAMP_FN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        plan_err!("{FLOOR_TIMESTAMP_FN} types its result from its digits literal")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let ([timestamp, _], [_, digits]) = (args.arg_fields, args.scalar_arguments) else {
            return plan_err!("{FLOOR_TIMESTAMP_FN} takes a TIMESTAMP and its digits");
        };
        let result = result_type(timestamp.data_type(), literal_digits(*digits)?)?;
        Ok(Arc::new(Field::new(self.name(), result, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [timestamp, ColumnarValue::Scalar(digits)] = args.args.as_slice() else {
            return exec_err!("{FLOOR_TIMESTAMP_FN} takes a TIMESTAMP and constant digits");
        };
        let array = timestamp.to_array(args.number_rows)?;
        Ok(ColumnarValue::Array(floor_timestamps(
            &array,
            literal_digits(Some(digits))?,
        )?))
    }
}

pub(super) fn register_floor_timestamp_udf(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(FloorTimestampUdf {
        signature: Signature::any(2, Volatility::Immutable),
    }));
}

#[cfg(test)]
#[path = "floor_timestamp_tests.rs"]
mod tests;
