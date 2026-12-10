use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{DataType, Float64Type};
use datafusion::execution::context::SessionContext;
use exasol_udf_sdk::context::UdfContext;
use exasol_udf_sdk::error::UdfError;
use exasol_udf_sdk::value::{ColumnInfo, Decimal, Value};
use futures::StreamExt;

use crate::scan::convert::arrow_value_at;
use crate::scan::emit::{
    check_declared_arity, check_emitted_dates_in_range, classify_scan_error, coerce_column,
    declared_output_columns, target_arrow_type,
};
use crate::scan::exasol_numeric::numeric_overflow;
use crate::scan::spec::{AggregatePlan, PartialAggColumn, ScanSpec, partial_column_name};
use crate::scan::storage_ref::ResolvedScanStorage;

use super::source::ScanSource;
use super::sql_support::{append_where, quote_ident};

/// Emits exactly one row per shard on the single-group path.
pub(super) async fn run_partial_aggregate(
    ctx: &mut dyn UdfContext,
    session_ctx: &SessionContext,
    spec: &ScanSpec,
    storage: &ResolvedScanStorage,
) -> Result<(), UdfError> {
    if let Some(group_keys) = &spec.common.group_keys
        && !group_keys.is_empty()
    {
        return run_grouped_partial_aggregate(ctx, session_ctx, spec, storage).await;
    }

    let secrets = storage.all_secret_values();
    let aggregates = spec
        .common
        .aggregates
        .as_deref()
        .expect("run_partial_aggregate called without aggregates");

    let source = ScanSource::register(session_ctx, spec, storage).await?;

    let sql = build_partial_agg_sql_filtered(
        aggregates,
        source.relation(),
        spec.common.filter.as_deref(),
    );

    let df = session_ctx
        .sql(&sql)
        .await
        .map_err(|e| UdfError::User(format!("partial aggregate SQL error: {e}")))?;

    let batches = df
        .collect()
        .await
        .map_err(|e| classify_scan_error(e, &secrets))?;

    // Both arms emit into the same EMITS clause, so the declaration is read once.
    let declared = declared_output_columns(ctx)?;

    // An aggregate always yields one row, even over an empty table; the NULL row is a backstop.
    let row = match batches.first() {
        Some(batch) if batch.num_rows() > 0 => {
            partial_row_from_batch(aggregates, batch, &declared)?
        }
        _ => emit_null_partial_row(aggregates, &declared)?,
    };

    ctx.emit(row)?;
    Ok(())
}

/// Group keys travel in their declared type, so every shard emits the same key values. An empty
/// shard emits zero rows, not a null fallback row: the outer wrapper re-groups partials.
async fn run_grouped_partial_aggregate(
    ctx: &mut dyn UdfContext,
    session_ctx: &SessionContext,
    spec: &ScanSpec,
    storage: &ResolvedScanStorage,
) -> Result<(), UdfError> {
    let secrets = storage.all_secret_values();
    let group_keys = spec
        .common
        .group_keys
        .as_deref()
        .expect("run_grouped_partial_aggregate called without group_keys");
    let aggregates = spec
        .common
        .aggregates
        .as_deref()
        .expect("run_grouped_partial_aggregate called without aggregates");

    let source = ScanSource::register(session_ctx, spec, storage).await?;

    let sql = build_grouped_partial_agg_sql(
        group_keys,
        aggregates,
        source.relation(),
        spec.common.filter.as_deref(),
    );

    let df = session_ctx
        .sql(&sql)
        .await
        .map_err(|e| UdfError::User(format!("grouped partial aggregate SQL error: {e}")))?;

    let mut stream = df
        .execute_stream()
        .await
        .map_err(|e| classify_scan_error(e, &secrets))?;

    let declared = declared_output_columns(ctx)?;

    while let Some(result) = stream.next().await {
        let batch = result.map_err(|e| classify_scan_error(e, &secrets))?;
        let columns = coerce_partial_agg_columns(&batch, group_keys.len(), &declared)?;

        for row_idx in 0..batch.num_rows() {
            let row_values = columns
                .iter()
                .map(|column| arrow_value_at(column.as_ref(), row_idx))
                .collect::<Result<Vec<Value>, UdfError>>()?;
            ctx.emit(row_values)?;
        }
        // Never hold two batches at once.
        drop(columns);
        drop(batch);
    }

    Ok(())
}

/// Group-key expressions are already-rendered DataFusion fragments, inserted verbatim, and so is
/// `from`, the source's FROM clause. No LIMIT: the outer wrapper applies it after re-grouping.
pub fn build_grouped_partial_agg_sql(
    group_keys: &[String],
    aggregates: &[AggregatePlan],
    from: &str,
    filter: Option<&str>,
) -> String {
    let mut select_items: Vec<String> = group_keys.to_vec();
    let partial_items: Vec<String> = aggregates
        .iter()
        .enumerate()
        .flat_map(|(i, plan)| partial_select_items(plan, i))
        .collect();
    select_items.extend(partial_items);

    let mut sql = format!("SELECT {} FROM {from}", select_items.join(", "));

    append_where(&mut sql, filter);

    sql.push_str(" GROUP BY ");
    sql.push_str(&group_keys.join(", "));

    sql
}

/// A counter column contributes `0` (the shard counted none) and a value column NULL. The order
/// from [`crate::scan::spec::AggKind::partial_columns`] is the whole contract, since the outer
/// wrapper addresses values positionally. `declared` is shared with the populated arm so both
/// emit the same `Value` variants.
fn emit_null_partial_row(
    aggregates: &[AggregatePlan],
    declared: &[ColumnInfo],
) -> Result<Vec<Value>, UdfError> {
    let columns: Vec<PartialAggColumn> = aggregates
        .iter()
        .flat_map(|plan| plan.kind.partial_columns())
        .copied()
        .collect();
    check_declared_arity(declared, columns.len())?;
    columns
        .iter()
        .zip(declared)
        .map(|(col, declared)| {
            if col.is_counter() {
                counter_zero(declared)
            } else {
                Ok(Value::Null)
            }
        })
        .collect()
}

/// Uses the same [`target_arrow_type`] resolution as the populated arm, so a zero and a real
/// count cannot reach the wire as different variants of one column.
fn counter_zero(declared: &ColumnInfo) -> Result<Value, UdfError> {
    let target = target_arrow_type(declared)?;
    match target {
        DataType::Int32 => Ok(Value::Int32(0)),
        DataType::Int64 => Ok(Value::Int64(0)),
        DataType::Float64 => Ok(Value::Double(0.0)),
        DataType::Decimal128(_, scale) => {
            let scale = u8::try_from(scale).map_err(|_| {
                UdfError::User(format!(
                    "emit failed: counter column {} declares scale {scale}, which is not a decimal scale",
                    declared.name
                ))
            })?;
            Ok(Value::Numeric(Decimal { unscaled: 0, scale }))
        }
        other => Err(UdfError::User(format!(
            "emit failed: counter column {} is declared {other:?}, which cannot carry a row count",
            declared.name
        ))),
    }
}

/// COLUMN CONTRACT: each plan at index `i` contributes the columns
/// [`crate::scan::spec::AggKind::partial_columns`] lists, named by [`partial_column_name`]. The
/// scan SELECT list, the fan-out EMITS clause (`partial_emits_items` in `adapter::pushdown`), and
/// the outer merge SELECT MUST agree on this order and count. `from` is the source's FROM clause,
/// spliced verbatim.
pub fn build_partial_agg_sql_filtered(
    aggregates: &[AggregatePlan],
    from: &str,
    filter: Option<&str>,
) -> String {
    let select_items: Vec<String> = aggregates
        .iter()
        .enumerate()
        .flat_map(|(i, plan)| partial_select_items(plan, i))
        .collect();

    let mut sql = format!("SELECT {} FROM {from}", select_items.join(", "));

    append_where(&mut sql, filter);

    sql
}

/// A rendered `arg_expr` is substituted VERBATIM, never re-quoted. A plan with neither
/// `arg_expr` nor `column` gets a self-describing sentinel instead of `""`, which DataFusion
/// would reject with an opaque `column "" not found`.
fn agg_arg_sql(plan: &AggregatePlan) -> String {
    const MISSING_AGG_ARG: &str = "__MISSING_AGG_ARGUMENT__";
    match plan.arg_expr.as_deref() {
        Some(expr) => expr.to_string(),
        None => quote_ident(plan.column.as_deref().unwrap_or(MISSING_AGG_ARG)),
    }
}

/// `COUNT(<arg>)` excludes NULLs. Stats use Welford's DOUBLE `VAR_POP`, since `SUM(x * x)` overflows;
/// `MIN = MAX` keeps a constant shard exact, which DataFusion's partition merge does not.
fn partial_select_items(plan: &AggregatePlan, i: usize) -> Vec<String> {
    let arg = agg_arg_sql(plan);
    plan.kind
        .partial_columns()
        .iter()
        .map(|col| {
            let expr = match col {
                PartialAggColumn::CountStar => "COUNT(*)".to_string(),
                PartialAggColumn::CountArg
                | PartialAggColumn::AvgCnt
                | PartialAggColumn::StatCnt => format!("COUNT({arg})"),
                PartialAggColumn::Sum | PartialAggColumn::AvgSum => format!("SUM({arg})"),
                PartialAggColumn::Min => format!("MIN({arg})"),
                PartialAggColumn::Max => format!("MAX({arg})"),
                PartialAggColumn::StatMean => format!(
                    "CASE WHEN MIN({arg}) = MAX({arg}) THEN CAST(MIN({arg}) AS DOUBLE) \
                     ELSE AVG(CAST({arg} AS DOUBLE)) END"
                ),
                PartialAggColumn::StatM2 => format!(
                    "CASE WHEN MIN({arg}) = MAX({arg}) THEN 0.0 \
                     ELSE VAR_POP(CAST({arg} AS DOUBLE)) * COUNT({arg}) END"
                ),
            };
            let name = partial_column_name(*col, i);
            format!(r#"{expr} AS "{name}""#)
        })
        .collect()
}

/// Column widths come from `partial_columns()`, the same owner [`partial_select_items`] used; a
/// re-derived count could silently shift every later aggregate's value.
fn partial_row_from_batch(
    aggregates: &[AggregatePlan],
    batch: &arrow::record_batch::RecordBatch,
    declared: &[ColumnInfo],
) -> Result<Vec<Value>, UdfError> {
    let columns = coerce_partial_agg_columns(batch, 0, declared)?;
    let mut row: Vec<Value> = Vec::with_capacity(columns.len());
    let mut col = 0usize;
    for plan in aggregates {
        let width = plan.kind.partial_columns().len();
        for column in columns.iter().skip(col).take(width) {
            row.push(arrow_value_at(column.as_ref(), 0)?);
        }
        col += width;
    }
    Ok(row)
}

/// The first `key_count` columns are group keys, the rest partial aggregates.
fn coerce_partial_agg_columns(
    batch: &arrow::record_batch::RecordBatch,
    key_count: usize,
    declared: &[ColumnInfo],
) -> Result<Vec<ArrayRef>, UdfError> {
    check_declared_arity(declared, batch.num_columns())?;
    // Before coercion, which reads a NaN as NULL.
    check_partials_not_nan(&batch.columns()[key_count.min(batch.num_columns())..])?;
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .zip(declared)
        .map(|(column, declared)| {
            let target = target_arrow_type(declared)?;
            coerce_column(column, declared, &target)
        })
        .collect::<Result<_, UdfError>>()?;
    check_emitted_dates_in_range(&columns, declared)?;
    Ok(columns)
}

/// Aggregate arguments read a stored NaN as NULL, so a NaN partial was computed, such as a `SUM`
/// of +Inf and -Inf, and native Exasol fails the query (#393). A group key may hold a stored NaN.
fn check_partials_not_nan(partials: &[ArrayRef]) -> Result<(), UdfError> {
    let nan = |c: &ArrayRef| {
        c.as_primitive_opt::<Float64Type>()
            .is_some_and(|c| c.iter().flatten().any(f64::is_nan))
    };
    if partials.iter().any(nan) {
        return Err(UdfError::User(numeric_overflow(
            "an aggregate evaluates to NaN, and Exasol's DOUBLE admits no non-finite value",
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "partial_agg_tests.rs"]
mod tests;

#[cfg(test)]
pub use tests::build_partial_agg_sql;
