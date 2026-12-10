//! The scalar function the scan wraps every pushed call in that may compute a non-finite DOUBLE,
//! which Exasol cannot hold, so the call fails the query as Exasol's own function does instead of
//! silently changing a pushed filter's row count (#394). The scan reads a stored NaN argument as
//! NULL before the call.

use super::exasol_numeric::numeric_overflow;
use super::raised_failure::RaisedFailure;
use arrow::array::AsArray;
use arrow::datatypes::{DataType, Float64Type};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::error::Error;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use vs_expression::CHECKED_FINITE_FN;

/// The non-finite result of the Exasol function `function`. Recognised BY TYPE via
/// [`find_checked_finite_error`], never by message text.
#[derive(Debug)]
pub(super) struct CheckedFiniteError {
    function: String,
    value: f64,
}

impl fmt::Display for CheckedFiniteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { function, value } = self;
        f.write_str(&numeric_overflow(format_args!(
            "{function} evaluates to {value} for an argument outside its domain or range, and \
             Exasol's DOUBLE admits no non-finite value"
        )))
    }
}

impl Error for CheckedFiniteError {}

/// DataFusion may wrap the error in `External`, `Context`, `ArrowError::ExternalError`, or an
/// `Arc`; walking `Error::source` recognises it through all of them.
pub(super) fn find_checked_finite_error(error: &DataFusionError) -> Option<&CheckedFiniteError> {
    let mut level: &(dyn Error + 'static) = error;
    loop {
        if let Some(found) = level.downcast_ref::<CheckedFiniteError>() {
            return Some(found);
        }
        level = level.source()?;
    }
}

/// Returns its first argument unchanged and raises on a non-finite `Float32` or `Float64` value.
/// Any other type passes through, so the pushdown need not know which type DataFusion computes.
/// `Immutable` keeps it eligible for the Parquet row filter, as the checked division is.
#[derive(Debug)]
struct CheckedFiniteUdf {
    signature: Signature,
    raised: Arc<RaisedFailure>,
}

impl CheckedFiniteUdf {
    fn new(raised: Arc<RaisedFailure>) -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
            raised,
        }
    }
}

/// The recorded failure is session state, not identity, so it is excluded from plan comparison.
impl PartialEq for CheckedFiniteUdf {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
    }
}

impl Eq for CheckedFiniteUdf {}

impl Hash for CheckedFiniteUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
    }
}

impl ScalarUDFImpl for CheckedFiniteUdf {
    fn name(&self) -> &str {
        CHECKED_FINITE_FN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        let [value, function] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{CHECKED_FINITE_FN} takes exactly two arguments, got {}",
                args.args.len()
            )));
        };
        let non_finite = match value.data_type() {
            DataType::Float32 | DataType::Float64 => {
                let values = value.to_array(args.number_rows)?;
                let widened = arrow::compute::cast(&values, &DataType::Float64)?;
                widened
                    .as_primitive::<Float64Type>()
                    .iter()
                    .flatten()
                    .find(|value| !value.is_finite())
            }
            _ => None,
        };
        let Some(value_found) = non_finite else {
            return Ok(value.clone());
        };
        let failure = CheckedFiniteError {
            function: match function {
                ColumnarValue::Scalar(name) => name.to_string(),
                ColumnarValue::Array(_) => CHECKED_FINITE_FN.to_string(),
            },
            value: value_found,
        };
        self.raised.record(failure.to_string());
        Err(DataFusionError::External(Box::new(failure)))
    }
}

/// Registers [`CHECKED_FINITE_FN`] on the scan session, so it reaches every pushed expression.
pub(super) fn register_checked_finite_udf(ctx: &SessionContext, raised: Arc<RaisedFailure>) {
    ctx.register_udf(ScalarUDF::from(CheckedFiniteUdf::new(raised)));
}

#[cfg(test)]
#[path = "checked_finite_tests.rs"]
mod tests;
