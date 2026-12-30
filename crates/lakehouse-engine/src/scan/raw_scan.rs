use arrow::datatypes::DataType;
use datafusion::common::config::{ConfigOptions, TableParquetOptions};
use datafusion::common::parquet_config::DFTimeUnit;
use datafusion::dataframe::DataFrame;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTableUrl};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::sql::sqlparser::parser::ParserError;
use exasol_udf_sdk::context::UdfContext;
use exasol_udf_sdk::error::UdfError;
use std::sync::Arc;
use tokio::sync::Semaphore;

use crate::scan::emit::{classify_scan_error, emit_stream};
use crate::scan::render_nested_column_as_json;
use crate::scan::shared_files::ReadBudget;
use crate::scan::spec::{
    FileEntry, NameMappingEntry, ProjectionItem, ScanSpec, reconstruct_abs_uri,
};
use crate::scan::storage_ref::ResolvedScanStorage;
use crate::scan::{diagnostics, emit_phase_telemetry};

use super::field_id_projection::{FieldIdResolution, build_logical_arrow_schema};
use super::object_store::validate_uniform_object_store_files;
use super::partition_values::PartitionedScanGroups;
use super::source::ScanSource;
use super::sql_support::{append_where, render_projection, render_sort_target};

pub(super) const SCAN_TARGET: &str = "scan_target";
const RAW_SQL_ERROR: &str = "DataFusion SQL error";
const JOIN_SQL_ERROR: &str = "join SQL error";

/// Streams the rows of the spec's source, one table or a broadcast join. Exposed so a host
/// integration test can drive the production streaming + telemetry path against a local Parquet
/// file.
pub async fn run_raw_scan_with_session(
    ctx: &mut dyn UdfContext,
    session_ctx: &SessionContext,
    spec: &ScanSpec,
    storage: &ResolvedScanStorage,
    timers: &mut diagnostics::PhaseTimers,
) -> Result<(), UdfError> {
    let df = build_dataframe(session_ctx, spec, storage).await?;
    emit_dataframe(ctx, df, storage, timers).await
}

async fn emit_dataframe(
    ctx: &mut dyn UdfContext,
    df: DataFrame,
    storage: &ResolvedScanStorage,
    timers: &mut diagnostics::PhaseTimers,
) -> Result<(), UdfError> {
    let secrets = storage.all_secret_values();
    let stream = df
        .execute_stream()
        .await
        .map_err(|e| classify_scan_error(e, &secrets))?;
    emit_stream(ctx, stream, &secrets, timers).await?;
    // Best-effort: a telemetry failure never fails an already-successful scan.
    emit_phase_telemetry(ctx, timers);
    Ok(())
}

/// `label` names the path whose SQL failed to plan.
pub(super) async fn plan_sql(
    ctx: &SessionContext,
    sql: &str,
    label: &str,
) -> Result<DataFrame, UdfError> {
    ctx.sql(sql).await.map_err(|e| match e.find_root() {
        DataFusionError::SQL(parse, _)
            if matches!(**parse, ParserError::RecursionLimitExceeded) =>
        {
            UdfError::User(format!(
                "{label}: the pushed expression nests deeper than the scan's parser limit of {} \
                 levels",
                vs_expression::SCAN_SQL_PARSER_LIMIT
            ))
        }
        _ => UdfError::User(format!("{label}: {e}")),
    })
}

pub(super) async fn physical_plan(df: DataFrame) -> Result<Arc<dyn ExecutionPlan>, UdfError> {
    df.create_physical_plan()
        .await
        .map_err(|e| UdfError::User(format!("physical plan error: {e}")))
}

/// Bounds every object-store read the delete path issues for one invocation, shared across all
/// its providers. Sized per call, never at process scope. Clamped to 1 because
/// `Semaphore::new(0)` would deadlock every read.
pub(super) fn delete_path_read_limiter(spec: &ScanSpec) -> Arc<Semaphore> {
    Arc::new(Semaphore::new(spec.common.tuning.s3_max_connections.max(1)))
}

pub(super) async fn build_dataframe(
    ctx: &SessionContext,
    spec: &ScanSpec,
    storage: &ResolvedScanStorage,
) -> Result<DataFrame, UdfError> {
    let source = ScanSource::register(ctx, spec, storage).await?;
    let label = if spec.common.join.is_some() {
        JOIN_SQL_ERROR
    } else {
        RAW_SQL_ERROR
    };
    let df = plan_sql(ctx, &build_row_sql(&source, spec), label).await?;
    // COUNT(DISTINCT) fan-out: each shard streams its distinct projected values and the outer
    // wrapper counts the union. The fan-out spec carries no LIMIT/ORDER BY, so this is exact.
    if spec.common.distinct {
        df.distinct()
            .map_err(|e| UdfError::User(format!("DataFusion distinct error: {e}")))
    } else {
        Ok(df)
    }
}

/// A `ListingTable` cannot attach the per-file base `ParquetAccessPlan` that applies positional
/// deletes, hence the custom provider, used for delete-free files too. Public so integration
/// tests can register the exact production provider as `scan_target`.
pub async fn register_files(
    ctx: &SessionContext,
    table_name: &str,
    spec: &ScanSpec,
    storage: &ResolvedScanStorage,
) -> Result<(), UdfError> {
    let delete_path_read_limiter = delete_path_read_limiter(spec);
    register_file_list(
        ctx,
        table_name,
        &spec.files,
        &spec.common.table_root,
        &spec.common.logical_schema,
        &spec.common.name_mapping,
        &spec.common.partition_columns,
        storage.primary(),
        delete_path_read_limiter,
        Arc::new(ReadBudget::new(&ctx.runtime_env().memory_pool)),
    )
    .await
}

/// A non-empty `logical_schema` installs the column-binding adapter (binding by field-id,
/// declared physical name, or own name across schema evolution); otherwise the schema is
/// inferred from the first file. `partition_columns`, and a `files` partition value for an unlisted
/// column, leave the file schema of the files that carry them and are materialized per file (see
/// [`PartitionedScanGroups`]). Each side of a join registers through this same
/// provider, so both apply their own deletes.
///
/// `delete_path_read_limiter` and `read_budget` must be the SAME `Arc`s for every call in one
/// invocation, including both join sides, so the instance stays within one budget of each.
///
/// [`ParquetScanTable`]: crate::scan::scan_table::ParquetScanTable
#[allow(clippy::too_many_arguments)]
pub(super) async fn register_file_list(
    ctx: &SessionContext,
    table_name: &str,
    files: &[FileEntry],
    table_root: &str,
    logical_schema: &[crate::scan::spec::LogicalField],
    name_mapping: &[NameMappingEntry],
    partition_columns: &[String],
    storage: &crate::scan::spec::StorageBackend,
    delete_path_read_limiter: Arc<Semaphore>,
    read_budget: Arc<ReadBudget>,
) -> Result<(), UdfError> {
    let first = files.first().ok_or_else(|| {
        UdfError::User(format!(
            "cannot register '{table_name}': the assigned file list is empty"
        ))
    })?;
    let first_abs = reconstruct_abs_uri(&first.path, table_root);

    // One object store is registered per table, keyed by the first file's scheme+host, so a
    // file under a different root would be read through the wrong store.
    validate_uniform_object_store_files(files, table_root, &first_abs)?;

    let object_store_url = ListingTableUrl::parse(&first_abs)
        .map_err(|e| UdfError::User(format!("invalid listing URL '{first_abs}': {e}")))?
        .object_store();

    // The adapter is installed whenever a logical schema is present, even if every field binds by
    // identity: only it provides per-file NULL-fill, `initial-default` substitution, and the
    // required-absent error.
    let secrets = storage.secret_values();
    let use_field_id_adapter = !logical_schema.is_empty();
    let table_schema = if use_field_id_adapter {
        build_logical_arrow_schema(logical_schema)
    } else {
        let listing_options = ListingOptions::new(Arc::new(int96_coerced_parquet_format()))
            .with_file_extension(".parquet");
        let first_url = ListingTableUrl::parse(&first_abs)
            .map_err(|e| UdfError::User(format!("invalid listing URL '{first_abs}': {e}")))?;
        listing_options
            .infer_schema(&ctx.state(), &first_url)
            .await
            .map_err(|e| classify_scan_error(e, &secrets))?
    };

    // A malformed encoded default surfaces as a user error.
    let field_id_resolution = FieldIdResolution::for_logical_schema(logical_schema, name_mapping)
        .map_err(UdfError::User)?;

    // A file's partition value wins over the data file, so its column leaves that file's schema.
    let schema = PartitionedScanGroups::split(table_schema, partition_columns, files)
        .map_err(|e| UdfError::User(format!("cannot register '{table_name}': {e}")))?;

    let table = crate::scan::scan_table::ParquetScanTable::new(
        object_store_url,
        schema,
        use_field_id_adapter,
        field_id_resolution,
        files.to_vec(),
        table_root.to_string(),
        storage,
        delete_path_read_limiter,
        read_budget,
    );

    ctx.register_table(table_name, Arc::new(table))
        .map_err(|e| UdfError::User(format!("failed to register table: {e}")))?;

    Ok(())
}

/// arrow-rs otherwise decodes INT96 as `Timestamp(Nanosecond)`, which overflows on far-future
/// values legacy writers such as Fivetran emit (#143). The single source of truth for both
/// schema inference ([`register_file_list`]) and decode ([`scan_table_parquet_format`]), since a
/// divergence would be a schema mismatch.
pub fn int96_coerced_parquet_format() -> ParquetFormat {
    let mut options = TableParquetOptions::default();
    // Microseconds match Iceberg's own readers, and an INT96 instant is UTC.
    options.global.coerce_int96 = Some(DFTimeUnit::Microsecond);
    options.global.coerce_int96_tz = Some("UTC".parse().expect("UTC is a valid time zone"));
    // Statistics pruning ignores an IN-list longer than this (default 20), so it covers the
    // largest key set the broadcast hash join pushes into the fact scan.
    options.global.max_in_list_size = ConfigOptions::default()
        .optimizer
        .hash_join_inlist_pushdown_max_distinct_values;
    ParquetFormat::default().with_options(options)
}

/// Read from the nested member descriptor because the logical schema tags every nested column
/// `utf8`, which is exactly why DataFusion approves a filter pushdown it then cannot honour.
pub(super) fn renders_nested_json(logical_schema: &[crate::scan::spec::LogicalField]) -> bool {
    logical_schema.iter().any(|field| field.nested.is_some())
}

pub(super) fn scan_renders_nested_json(spec: &ScanSpec) -> bool {
    renders_nested_json(&spec.common.logical_schema)
        || spec
            .common
            .join
            .as_ref()
            .is_some_and(|join| renders_nested_json(&join.logical_schema))
}

/// Set on the table's own options because `ParquetSource::try_pushdown_filters` ORs session and
/// table flags: a table-level `true` can widen per table, a session-level one cannot narrow.
pub(super) fn row_filter_pushdown_parquet_format() -> ParquetFormat {
    let mut options = int96_coerced_parquet_format().options().clone();
    options.global.pushdown_filters = true;
    ParquetFormat::default().with_options(options)
}

/// A table with a JSON-rendered nested column reads WITHOUT row-filter pushdown: DataFusion
/// approves it against the logical `Utf8` column, removes the `FilterExec`, then drops the
/// conjunct at file open against the physical nested schema, so the predicate is applied nowhere.
/// The cost is losing row-level pushdown for all of that table's columns.
///
/// Statistics, page-index, and bloom-filter pruning stay ON by measured decision: leaf min/max
/// of a nested column would falsely exclude rendered documents, but the pruning predicate is
/// built from the adapted (rendered) expression, finding no `Column` leaf, and row-group
/// pruning cannot map a nested field to a leaf. `tests/it/scan_parquet_pruning.rs` pins this.
pub(super) fn scan_table_parquet_format(resolution: &FieldIdResolution) -> ParquetFormat {
    if resolution.nested_members.is_empty() {
        row_filter_pushdown_parquet_format()
    } else {
        int96_coerced_parquet_format()
    }
}

/// Exposed so plan-shape and pruning-parity integration tests can inspect the production
/// pipeline without an S3 store.
pub async fn build_raw_scan_physical_plan(
    ctx: &SessionContext,
    spec: &ScanSpec,
) -> Result<Arc<dyn ExecutionPlan>, UdfError> {
    let sql = build_scan_sql(ctx, SCAN_TARGET, spec).await?;
    physical_plan(plan_sql(ctx, &sql, RAW_SQL_ERROR).await?).await
}

/// The legacy SQL paths build plain SQL text and cannot substitute a `PhysicalExpr` as
/// `FieldIdExprAdapter` does, so they call the encoder by this function name.
pub(super) const NESTED_JSON_RENDER_UDF_NAME: &str = "lakehouse_render_nested_json";

/// `Signature::any` because the nested types' inner types vary; the encoder rejects bad input.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NestedJsonRenderUdf {
    signature: Signature,
}

impl NestedJsonRenderUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NestedJsonRenderUdf {
    fn name(&self) -> &str {
        NESTED_JSON_RENDER_UDF_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        let rendered = render_nested_column_as_json(&array)?;
        Ok(ColumnarValue::Array(Arc::new(rendered)))
    }
}

/// Registered once per session at context construction.
pub(super) fn register_nested_json_render_udf(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(NestedJsonRenderUdf::new()));
}

/// The row SQL over a table already registered as `table_name`.
pub(super) async fn build_scan_sql(
    ctx: &SessionContext,
    table_name: &str,
    spec: &ScanSpec,
) -> Result<String, UdfError> {
    let source = ScanSource::table(ctx, table_name, spec.common.binary_as_string).await?;
    Ok(build_row_sql(&source, spec))
}

/// The row shape over any source: the projection, the filter, and the per-shard window, which
/// runs after a join and its `WHERE`, never on either side's scan.
pub(super) fn build_row_sql(source: &ScanSource, spec: &ScanSpec) -> String {
    let all_columns: Vec<ProjectionItem>;
    let projection = if spec.common.projection.is_empty() {
        all_columns = source
            .columns()
            .cloned()
            .map(ProjectionItem::Column)
            .collect();
        &all_columns
    } else {
        &spec.common.projection
    };

    let select_clause = render_projection(projection, |column| source.column_type(column));
    let mut sql = format!("SELECT {select_clause} FROM {}", source.relation());
    append_where(&mut sql, spec.common.filter.as_deref());

    // Direction and NULL placement render through the same seam as the adapter's outer merge
    // SQL, so shard and merge sorts rank identically. Before LIMIT so DataFusion folds it into a
    // bounded TopK.
    let (order_by, limit) = spec.common.row_window();
    if !order_by.is_empty() {
        let elements: Vec<String> = order_by
            .iter()
            .map(|key| {
                let data_type = source.column_type(&key.column);
                key.render_ordered(&render_sort_target(&key.column, data_type))
            })
            .collect();
        sql.push_str(" ORDER BY ");
        sql.push_str(&elements.join(", "));
    }

    if let Some(limit) = limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }

    sql
}

#[cfg(test)]
#[path = "raw_scan_tests.rs"]
mod tests;
