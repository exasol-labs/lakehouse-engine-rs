//! The scan function the DataFusion dialect renders `DATE_TRUNC` to a month, quarter, or year
//! as. DataFusion's `date_trunc` passes these units through nanoseconds, which span only 1677 to
//! 2262.

use arrow::array::{ArrayRef, AsArray, Date32Array, TimestampMicrosecondArray};
use arrow::compute::cast;
use arrow::datatypes::{
    DataType, Date32Type, Int64Type, TimeUnit, TimestampMicrosecondType, TimestampNanosecondType,
};
use chrono::{Datelike, NaiveDate};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;
use vs_expression::DATE_TRUNC_FN;

const TIMESTAMP_MICROS: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);
const MICROS_PER_DAY: i64 = 86_400_000_000;
const NANOS_PER_DAY: i64 = 1_000 * MICROS_PER_DAY;
/// `NaiveDate::num_days_from_ce` of 1970-01-01.
const EPOCH_FROM_CE: i32 = 719_163;

/// The first day of the `unit` holding `days` from 1970-01-01, or `None` for another unit or a
/// date chrono cannot hold.
pub(super) fn first_day(days: i32, unit: &str) -> Option<i32> {
    let date = NaiveDate::from_num_days_from_ce_opt(days.checked_add(EPOCH_FROM_CE)?)?;
    let month = match unit {
        "month" => date.month(),
        "quarter" => date.month() - (date.month() - 1) % 3,
        "year" => 1,
        _ => return None,
    };
    Some(NaiveDate::from_ymd_opt(date.year(), month, 1)?.num_days_from_ce() - EPOCH_FROM_CE)
}

/// The first microsecond of the `unit` holding `count` units of `per_day` from 1970-01-01.
pub(super) fn first_instant(count: i64, per_day: i64, unit: &str) -> Option<i64> {
    let days = i32::try_from(count.div_euclid(per_day)).ok()?;
    Some(i64::from(first_day(days, unit)?) * MICROS_PER_DAY)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DateTruncUdf {
    signature: Signature,
}

impl ScalarUDFImpl for DateTruncUdf {
    fn name(&self) -> &str {
        DATE_TRUNC_FN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [_, DataType::Date32] => Ok(DataType::Date32),
            [_, DataType::Timestamp(..)] => Ok(TIMESTAMP_MICROS),
            _ => plan_err!(
                "{DATE_TRUNC_FN} takes a unit and a Date32 or Timestamp, got {arg_types:?}"
            ),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [ColumnarValue::Scalar(ScalarValue::Utf8(Some(unit))), source] = args.args.as_slice()
        else {
            return exec_err!("{DATE_TRUNC_FN} takes a unit literal and a source");
        };
        let truncate = |days: i32| match first_day(days, unit) {
            Some(first) => Ok(first),
            None => exec_err!("{DATE_TRUNC_FN} cannot truncate day {days} to '{unit}'"),
        };
        let source = source.to_array(args.number_rows)?;
        let truncated: ArrayRef = if let Some(dates) = source.as_primitive_opt::<Date32Type>() {
            let days: Result<Date32Array> =
                dates.iter().map(|d| d.map(truncate).transpose()).collect();
            Arc::new(days?)
        } else {
            // Nanoseconds are read as they are, because Arrow's cast truncates toward zero.
            let (values, per_day) = match source.as_primitive_opt::<TimestampNanosecondType>() {
                Some(nanos) => (nanos.clone().reinterpret_cast::<Int64Type>(), NANOS_PER_DAY),
                None => (
                    cast(&source, &TIMESTAMP_MICROS)?
                        .as_primitive::<TimestampMicrosecondType>()
                        .reinterpret_cast::<Int64Type>(),
                    MICROS_PER_DAY,
                ),
            };
            let micros: Result<TimestampMicrosecondArray> = values
                .iter()
                .map(|value| {
                    value
                        .map(|count| match first_instant(count, per_day, unit) {
                            Some(first) => Ok(first),
                            None => {
                                exec_err!("{DATE_TRUNC_FN} cannot truncate {count} to '{unit}'")
                            }
                        })
                        .transpose()
                })
                .collect();
            Arc::new(micros?)
        };
        Ok(ColumnarValue::Array(truncated))
    }
}

pub(super) fn register_date_trunc_udf(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(DateTruncUdf {
        signature: Signature::any(2, Volatility::Immutable),
    }));
}

#[cfg(test)]
#[path = "date_trunc_tests.rs"]
mod tests;
