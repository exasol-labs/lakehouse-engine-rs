use crate::scan::checked_div::find_checked_float_div_error;
use crate::scan::checked_finite::find_checked_finite_error;
use crate::scan::convert::check_date32_in_exasol_range;
use crate::scan::diagnostics::PhaseTimers;
use crate::scan::exasol_numeric::numeric_overflow;
use crate::scan::raised_failure::session_raised_failure;
use crate::types::exasol_type::{ExasolType, UdfColumnType, exasol_type_from_column_info};
use crate::types::mapping::{arrow_time_unit, emitted_unit};
use arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::CastOptions;
use arrow::compute::kernels::cast::cast_with_options;
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Float32Type, Float64Type, Schema, TimeUnit,
};
use arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::SendableRecordBatchStream;
use exasol_udf_sdk::context::{EmitBatch, UdfContext};
use exasol_udf_sdk::error::UdfError;
use exasol_udf_sdk::value::{ColumnInfo, ExaType};
use futures::StreamExt;
use std::sync::Arc;
use vs_expression::timestamp::TimestampUnit;

/// Each batch is emitted then dropped before the next fetch, never collected. Every column is
/// coerced to the Arrow type its declared `ExaType` accepts: the physical Parquet type can
/// diverge from the VS-declared logical type, and `emit_batch` rejects ANY mismatch. `secrets`
/// are the literal credential values stripped from any surfaced error.
pub async fn emit_stream(
    ctx: &mut dyn UdfContext,
    mut stream: SendableRecordBatchStream,
    secrets: &[&str],
    timers: &mut PhaseTimers,
) -> Result<u64, UdfError> {
    let declared = declared_output_columns(ctx)?;
    let mut total: u64 = 0;
    timers.seal_startup();
    loop {
        timers.import_started();
        let next = stream.next().await;
        timers.import_ended();

        let Some(result) = next else { break };

        timers.emit_started();
        let emit_result = emit_one_batch(ctx, result, secrets, &declared);
        timers.emit_ended();
        total += emit_result?;
    }
    Ok(total)
}

/// Factored out so the emit phase timer brackets exactly coercion + `emit_batch`.
fn emit_one_batch(
    ctx: &mut dyn UdfContext,
    result: Result<RecordBatch, DataFusionError>,
    secrets: &[&str],
    declared: &[ColumnInfo],
) -> Result<u64, UdfError> {
    let batch = result.map_err(|e| classify_scan_error(e, secrets))?;
    let batch = coerce_batch_to_exa_types(batch, declared)?;
    let rows = batch.num_rows() as u64;
    ctx.emit_batch(&batch)?;
    drop(batch);
    Ok(rows)
}

/// The generated `EMITS (...)` clause is the only declaration of the output schema, so it is
/// read here rather than from a second copy in the scan spec. Cloned because the context's
/// borrow cannot outlive the `&mut` borrow `emit_batch` needs.
pub(crate) fn declared_output_columns(ctx: &dyn UdfContext) -> Result<Vec<ColumnInfo>, UdfError> {
    (0..ctx.output_column_count())
        .map(|idx| {
            ctx.output_column(idx).cloned().map_err(|e| {
                UdfError::User(format!(
                    "emit failed: declared output column {idx} could not be read: {e}"
                ))
            })
        })
        .collect()
}

/// Shared by both emit paths so a mismatched declaration fails identically on each.
pub(crate) fn check_declared_arity(
    declared: &[ColumnInfo],
    produced: usize,
) -> Result<(), UdfError> {
    if declared.len() == produced {
        return Ok(());
    }
    Err(UdfError::User(format!(
        "emit failed: the call declares {} output column(s) but the scan produced {produced}",
        declared.len()
    )))
}

/// Keyed on the Arrow type, not the declaration, because a `GROUP BY` key is declared `VARCHAR`
/// yet leaves as Date32. Errors name `declared[i].name` for `columns[i]`.
pub(crate) fn check_emitted_dates_in_range(
    columns: &[ArrayRef],
    declared: &[ColumnInfo],
) -> Result<(), UdfError> {
    columns
        .iter()
        .zip(declared)
        .try_for_each(|(column, declared)| check_date32_in_exasol_range(column, &declared.name))
}

/// `declared[i]` is positionally aligned with the batch columns. Matching columns are kept as
/// the same `Arc`, and a fully matching batch is returned untouched.
pub fn coerce_batch_to_exa_types(
    batch: RecordBatch,
    declared: &[ColumnInfo],
) -> Result<RecordBatch, UdfError> {
    let schema = batch.schema();
    check_declared_arity(declared, schema.fields().len())?;

    // Resolved up front so a drifted declaration is reported before any column is rebuilt.
    let targets: Vec<DataType> = declared
        .iter()
        .map(target_arrow_type)
        .collect::<Result<_, _>>()?;

    if schema
        .fields()
        .iter()
        .zip(&targets)
        .all(|(f, t)| f.data_type() == t)
        && !batch.columns().iter().any(holds_nan)
    {
        check_emitted_dates_in_range(batch.columns(), declared)?;
        return Ok(batch);
    }

    let mut new_fields = Vec::with_capacity(schema.fields().len());
    let mut new_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());

    for (((field, col), column), target) in schema
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(declared)
        .zip(&targets)
    {
        let coerced = coerce_column(col, column, target)?;
        new_fields.push(Field::new(
            field.name(),
            coerced.data_type().clone(),
            field.is_nullable() || coerced.null_count() > 0,
        ));
        new_columns.push(coerced);
    }

    check_emitted_dates_in_range(&new_columns, declared)?;
    let new_schema = Arc::new(Schema::new(new_fields));
    RecordBatch::try_new(new_schema, new_columns).map_err(|e| {
        UdfError::User(format!(
            "emit failed: the coerced batch is not well formed: {e}"
        ))
    })
}

/// Deliberately strict (`safe: false`): a lenient cast's NULL for an unrepresentable value
/// would be merged by Exasol's outer wrapper as "this shard contributed nothing" instead of
/// surfacing as the error it is.
pub(crate) fn coerce_column(
    column: &ArrayRef,
    declared: &ColumnInfo,
    target: &DataType,
) -> Result<ArrayRef, UdfError> {
    let target = &emitted_target(column.data_type(), target);
    if column.data_type() == target {
        return Ok(nan_as_null(column.clone()));
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(column.as_ref(), target, &options)
        .map(nan_as_null)
        .map_err(|e| {
            if let DataType::Decimal128(p, s) = target
                && column.data_type().is_decimal()
            {
                return UdfError::User(numeric_overflow(format!(
                    "output column {} exceeds DECIMAL({p},{s}): {e}",
                    declared.name
                )));
            }
            UdfError::User(format!(
                "emit failed: output column {} could not be coerced from {:?} to {target:?}: {e}",
                declared.name,
                column.data_type()
            ))
        })
}

/// Exasol's DOUBLE has no NaN, and Exasol counts an emitted one in `COUNT(DISTINCT)` although it
/// displays it as NULL (#393).
fn nan_as_null(column: ArrayRef) -> ArrayRef {
    fn masked<T: ArrowPrimitiveType>(
        column: &ArrayRef,
        is_nan: impl Fn(T::Native) -> bool,
    ) -> ArrayRef {
        let array = column.as_primitive::<T>();
        let valid = NullBuffer::new(BooleanBuffer::collect_bool(array.len(), |row| {
            !is_nan(array.value(row))
        }));
        let nulls = NullBuffer::union(array.nulls(), Some(&valid));
        Arc::new(PrimitiveArray::<T>::new(array.values().clone(), nulls))
    }
    if !holds_nan(&column) {
        return column;
    }
    match column.data_type() {
        DataType::Float64 => masked::<Float64Type>(&column, f64::is_nan),
        DataType::Float32 => masked::<Float32Type>(&column, f32::is_nan),
        _ => column,
    }
}

fn holds_nan(column: &ArrayRef) -> bool {
    match column.data_type() {
        DataType::Float64 => column
            .as_primitive::<Float64Type>()
            .values()
            .iter()
            .any(|v| v.is_nan()),
        DataType::Float32 => column
            .as_primitive::<Float32Type>()
            .values()
            .iter()
            .any(|v| v.is_nan()),
        _ => false,
    }
}

/// `target`, except that a timestamp coarser than it widens only to milliseconds: the SLC emits
/// any finer unit, and nanoseconds would add their 1677 to 2262 range (`emitted_unit`).
fn emitted_target(column: &DataType, target: &DataType) -> DataType {
    match (column, target) {
        (DataType::Timestamp(held, None), DataType::Timestamp(declared, None))
            if held < declared =>
        {
            DataType::Timestamp((*held).max(TimeUnit::Millisecond), None)
        }
        _ => target.clone(),
    }
}

/// The scan's layer over the one column-metadata reader: the integer bins emit as the
/// `Int32` and `Int64` Exasol reported, and an unrecognized column as `Utf8` JSON text.
pub(crate) fn target_arrow_type(declared: &ColumnInfo) -> Result<DataType, UdfError> {
    let exasol_type = match (&declared.typ, exasol_type_from_column_info(declared)) {
        (ExaType::Int32, _) => return Ok(DataType::Int32),
        (ExaType::Int64, _) => return Ok(DataType::Int64),
        (ExaType::Numeric { precision, scale }, UdfColumnType::Unrecognized { .. }) => {
            return Err(drifted_decimal(declared, *precision, *scale));
        }
        (_, UdfColumnType::Unrecognized { .. }) => return Ok(DataType::Utf8),
        (_, UdfColumnType::Known(exasol_type)) => exasol_type,
    };
    Ok(match exasol_type {
        ExasolType::Boolean => DataType::Boolean,
        ExasolType::DoublePrecision => DataType::Float64,
        ExasolType::Decimal(decimal) => {
            DataType::Decimal128(decimal.precision(), decimal.scale() as i8)
        }
        ExasolType::Date => DataType::Date32,
        ExasolType::Timestamp { precision }
        | ExasolType::TimestampWithLocalTimeZone { precision } => DataType::Timestamp(
            arrow_time_unit(emitted_unit(TimestampUnit::holding(precision))),
            None,
        ),
        _ => DataType::Utf8,
    })
}

/// A pair outside Exasol's DECIMAL domain is drift: fail rather than put text into a numeric column.
fn drifted_decimal(declared: &ColumnInfo, precision: u32, scale: u32) -> UdfError {
    UdfError::User(format!(
        "emit failed: output column {} is declared NUMERIC with precision {precision} \
         and scale {scale}, which is not a decimal the emit boundary can represent",
        declared.name
    ))
}

/// A checked numeric failure is recognised first, BY TYPE, so a user's division by zero or
/// out-of-domain function is not framed as a storage failure. `find_root()` sees `ResourcesExhausted` through any
/// `Context`/`External`/`ArrowError` nesting (DataFusion's sort wraps OOM with `.context()`).
/// Credential redaction applies on every path.
pub fn classify_scan_error(e: DataFusionError, secrets: &[&str]) -> UdfError {
    if let Some(division) = find_checked_float_div_error(&e) {
        return raised_failure_error(&division.to_string(), secrets);
    }
    if let Some(failure) = find_checked_finite_error(&e) {
        return raised_failure_error(&failure.to_string(), secrets);
    }
    match e.find_root() {
        DataFusionError::ResourcesExhausted(msg) => resources_exhausted_error(msg, secrets),
        _ => redact_storage_error(error_chain(&e), secrets),
    }
}

/// Takes the raised message alone, never a wrapped error: a `.context()` string can carry a
/// credential-bearing fragment.
fn raised_failure_error(failure: &str, secrets: &[&str]) -> UdfError {
    UdfError::User(redact_error_text(failure, secrets))
}

const CONCURRENT_FAILURE_PREAMBLE: &str = "the scan also surfaced:";

/// Our own text, unlike DataFusion's wording, so [`reframe_raised_failure`] can match on it.
const MEMORY_EXHAUSTED_LABEL: &str = "scan failed: memory exhausted (ResourcesExhausted):";

/// The Parquet row filter flattens a raised failure to text (#370), so the session's record
/// replaces it, keeping only a memory exhaustion after it. Redacts with a join's full secret set.
pub fn reframe_raised_failure(
    session: &SessionContext,
    error: UdfError,
    secrets: &[&str],
) -> UdfError {
    let Some(recorded) = session_raised_failure(session) else {
        return error;
    };
    let raised = raised_failure_error(&recorded, secrets);
    let surfaced = error.to_string();
    if !surfaced.contains(MEMORY_EXHAUSTED_LABEL) {
        return raised;
    }
    let safe = redact_error_text(&surfaced, secrets);
    UdfError::User(format!("{raised}; {CONCURRENT_FAILURE_PREAMBLE} {safe}"))
}

/// Only the innermost `msg` is surfaced: a wrapping `.context()` may carry credential-bearing
/// fragments. Opens with [`MEMORY_EXHAUSTED_LABEL`] for [`reframe_raised_failure`].
fn resources_exhausted_error(msg: &str, secrets: &[&str]) -> UdfError {
    let safe = redact_error_text(msg, secrets);
    UdfError::User(format!("{MEMORY_EXHAUSTED_LABEL} {safe}"))
}

/// Strips literal `secrets` first, catching S3 XML/signature shapes that embed the raw key
/// without a recognizable label, then applies the label-based heuristic.
pub fn redact_storage_error(msg: String, secrets: &[&str]) -> UdfError {
    let safe = redact_error_text(&msg, secrets);
    UdfError::User(format!(
        "scan failed: assigned data could not be read: {safe}"
    ))
}

/// Every scan error passes here once, at the scan boundary, so a site that formats a raw
/// error cannot leak a secret.
pub(super) fn redact_scan_error(error: UdfError, secrets: &[&str]) -> UdfError {
    let redact = |msg: String| redact_error_text(&msg, secrets);
    match error {
        UdfError::User(msg) => UdfError::User(redact(msg)),
        UdfError::Unimplemented(msg) => UdfError::Unimplemented(redact(msg)),
        UdfError::Type(msg) => UdfError::Type(redact(msg)),
        UdfError::ConnectBack(msg) => UdfError::ConnectBack(redact(msg)),
        UdfError::Connection(msg) => UdfError::Connection(redact(msg)),
    }
}

pub use lakehouse_catalog::{
    error_chain, redact_credentials, redact_error_text, redact_secret_values,
};

#[cfg(test)]
#[path = "emit_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "declared_columns_test_support_tests.rs"]
pub(in crate::scan) mod declared_columns_test_support;
