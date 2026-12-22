use std::sync::Arc;

use delta_kernel::schema::{ColumnMetadataKey, MetadataValue, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use exasol_udf_sdk::error::UdfError;
use vs_expression::Expr;

use super::catalog_declaration::COLUMN_MAPPING_MODE_PROPERTY;
use super::delta_predicate::to_delta_predicate;
use super::delta_protocol::ensure_readable;
use super::delta_replay::{DeltaSnapshot, OpenError};
use super::{LoadedTable, PlannedFiles, UdfFuture, hex_binary_partition_values, redacted};
use crate::adapter::column_notes::DeclaredSchema;
use crate::scan::spec::{FileEntry, LogicalField};
use lakehouse_catalog::{
    CatalogColumn, CatalogCommits, CatalogTable, CatalogTableIdent, CatalogTableType,
    ColumnSourceType, StorageBackend, TableFormat,
};
use object_store::ObjectStore;

#[cfg(test)]
#[path = "delta_table_tests.rs"]
mod tests;

/// A Delta table at the version that was current when its log was opened. Each prune plans the
/// declaration it receives; the log supplies only the gate, the active files, and their deletion
/// vectors and partition values. The effective backend leaves with the planned files: the scan
/// must read files through the same backend the log was read through.
pub(in crate::adapter::pushdown) struct DeltaTable {
    snapshot: Arc<DeltaSnapshot>,
    table_root: String,
    effective_storage: StorageBackend,
}

impl DeltaTable {
    /// Reads the log through `effective_storage`, which built `store`. The protocol gate runs
    /// here, so a `DeltaTable`'s existence proves its protocol was checked. `commits` pins a
    /// catalog-managed table to its ratified version, and is `None` for every other table.
    pub(in crate::adapter::pushdown) async fn open(
        table_root: &str,
        effective_storage: StorageBackend,
        store: Arc<dyn ObjectStore>,
        commits: Option<CatalogCommits>,
    ) -> Result<Self, UdfError> {
        let root = table_root.to_string();
        let snapshot = off_the_runtime(move || {
            let snapshot = DeltaSnapshot::open(store, &root, commits)?;
            ensure_readable(snapshot.reader_features()).map_err(|refusal| {
                UdfError::User(format!("cannot read Delta table root '{root}': {refusal}"))
            })?;
            Ok(snapshot)
        })
        .await
        // Replay knows no secrets, so an object-store error that echoes one is redacted here.
        .map_err(|error| redacted(error, &effective_storage.secret_values()))?;
        Ok(Self {
            snapshot: Arc::new(snapshot),
            table_root: table_root.to_string(),
            effective_storage,
        })
    }
}

/// Declares a Delta table from its current snapshot alone, as a catalog would: each column's
/// Spark type JSON, the partition columns, and the column-mapping mode in force. The inner error
/// names why the kernel refused the snapshot. A failed storage read is the outer error. The
/// protocol gate does not run: a gated table is still declared, and its queries fail at pushdown.
pub(crate) async fn declare_from_storage(
    table_root: &str,
    effective_storage: &StorageBackend,
    store: Arc<dyn ObjectStore>,
    ident: CatalogTableIdent,
) -> Result<Result<CatalogTable, String>, UdfError> {
    let secrets = effective_storage.secret_values();
    let root = table_root.to_string();
    let opened = off_the_runtime(move || Ok(DeltaSnapshot::open(store, &root, None))).await?;
    let snapshot = match opened {
        Ok(snapshot) => snapshot,
        Err(OpenError::Refused(refusal)) => {
            return Ok(Err(redacted(refusal, &secrets).to_string()));
        }
        Err(error) => return Err(redacted(error.into(), &secrets)),
    };
    let columns = snapshot
        .schema()
        .fields()
        .map(|field| {
            let type_json = serde_json::to_string(field).ok();
            CatalogColumn::new(field.name(), ColumnSourceType::Spark { type_json })
        })
        .collect();
    let mode = match snapshot.column_mapping_mode() {
        ColumnMappingMode::None => "none",
        ColumnMappingMode::Id => "id",
        ColumnMappingMode::Name => "name",
    };
    Ok(Ok(CatalogTable {
        ident,
        table_type: CatalogTableType::Table,
        storage_location: Some(table_root.to_string()),
        format: TableFormat::Delta,
        vended_credential_key: None,
        partition_columns: snapshot.partition_columns(),
        columns,
        metadata_location: None,
        properties: [(COLUMN_MAPPING_MODE_PROPERTY.to_string(), mode.to_string())].into(),
        comment: None,
    }))
}

impl LoadedTable for DeltaTable {
    /// `name_mapping` is always empty: a physical-name binding lives on its own
    /// [`LogicalField`], which the scan side consults before any table-level mapping, so a
    /// mapping here would be unreachable and a second home for the same decision.
    fn prune<'a>(
        &'a self,
        declared: &'a DeclaredSchema,
        filter: Option<&'a Expr>,
    ) -> UdfFuture<'a, PlannedFiles> {
        Box::pin(async move {
            let snapshot = Arc::clone(&self.snapshot);
            let declared = declared.clone();
            let filter = filter.cloned();
            let files =
                off_the_runtime(move || declared_files(&snapshot, &declared, filter.as_ref()))
                    .await
                    .map_err(|error| redacted(error, &self.effective_storage.secret_values()))?;
            Ok(PlannedFiles {
                files,
                effective_storage: self.effective_storage.clone(),
                table_root: self.table_root.clone(),
                name_mapping: Vec::new(),
                row_source: crate::scan::spec::RowSource::FileContents,
            })
        })
    }
}

/// `delta_kernel`'s read path is synchronous and blocks on its own executor, so it runs on the
/// blocking pool: a current-thread runtime then keeps driving a request's other legs meanwhile.
async fn off_the_runtime<T: Send + 'static>(
    read: impl FnOnce() -> Result<T, UdfError> + Send + 'static,
) -> Result<T, UdfError> {
    tokio::task::spawn_blocking(read).await.map_err(|joined| {
        UdfError::User(format!("the Delta log read did not complete: {joined}"))
    })?
}

/// Filter columns and partition values resolve through each column's recorded binding key, as
/// PROTOCOL.md § Column Mapping resolves "partition values and column level statistics".
fn declared_files(
    snapshot: &DeltaSnapshot,
    declared: &DeclaredSchema,
    filter: Option<&Expr>,
) -> Result<Vec<FileEntry>, UdfError> {
    let schema = snapshot.schema();
    ensure_binding_keys_follow_mode(declared, snapshot.column_mapping_mode())?;
    let partition_fields = checked_partition_fields(&schema, snapshot, declared)?;
    ensure_no_relaxed_nullability(&schema, declared)?;
    let columns: Vec<(&str, &StructField)> = declared
        .logical_schema
        .iter()
        .filter_map(|field| Some((field.name.as_str(), snapshot_field(&schema, field)?)))
        .collect();
    let prune = filter
        .and_then(|filter| to_delta_predicate(filter, &columns))
        .map(Arc::new);
    let mapped = snapshot.column_mapping_mode() != ColumnMappingMode::None;
    let logged_keys: Vec<(&String, &String)> = declared
        .partition_columns
        .iter()
        .zip(partition_fields)
        .map(|(name, field)| {
            let physical_name = physical_name_of(field).filter(|_| mapped);
            (name, physical_name.unwrap_or(field.name()))
        })
        .collect();

    let mut files: Vec<FileEntry> = snapshot
        .active_files(prune)?
        .into_iter()
        .map(|mut file| {
            let mut logged = std::mem::take(&mut file.partition_values);
            file.partition_values = logged_keys
                .iter()
                .filter_map(|(name, key)| Some(((*name).clone(), logged.remove(*key)?)))
                .collect();
            file
        })
        .collect();
    hex_binary_partition_values(&mut files, &declared.logical_schema);
    Ok(files)
}

/// Refuses rather than derives: a declaration binding by the wrong key would bind the scan to the
/// wrong file columns after a rename.
fn ensure_binding_keys_follow_mode(
    declared: &DeclaredSchema,
    mode: ColumnMappingMode,
) -> Result<(), UdfError> {
    let mode_key = (
        mode == ColumnMappingMode::Id,
        mode == ColumnMappingMode::Name,
    );
    let key = |field: &&LogicalField| (field.field_id.is_some(), field.physical_name.is_some());
    match declared
        .logical_schema
        .iter()
        .find(|field| key(field) != mode_key)
    {
        Some(field) => Err(disagreement(
            &declared.table,
            format!(
                "its column-mapping mode is '{}', but the declaration of column '{}' does not \
                 carry exactly the binding key that mode selects",
                format!("{mode:?}").to_lowercase(),
                field.name
            ),
        )),
        None => Ok(()),
    }
}

/// The snapshot fields of the declared partition columns, in the log's order. A mismatch would bind
/// partition values to the wrong columns.
fn checked_partition_fields<'s>(
    schema: &'s StructType,
    snapshot: &DeltaSnapshot,
    declared: &DeclaredSchema,
) -> Result<Vec<&'s StructField>, UdfError> {
    let log_partitions = snapshot.partition_columns();
    let partition_fields: Vec<Option<&StructField>> = declared
        .partition_columns
        .iter()
        .map(|name| {
            snapshot_field(
                schema,
                declared
                    .logical_schema
                    .iter()
                    .find(|field| field.name == *name)?,
            )
        })
        .collect();
    let partitioned_by = partition_fields
        .iter()
        .map(|field| field.map(StructField::name));
    if !partitioned_by.eq(log_partitions.iter().map(Some)) {
        return Err(disagreement(
            &declared.table,
            format!(
                "it partitions by {log_partitions:?}, but the declaration partitions by {:?}",
                declared.partition_columns
            ),
        ));
    }
    Ok(partition_fields.into_iter().flatten().collect())
}

/// DataFusion folds `c IS NULL` to `false` on a non-nullable field, so a column the log allows
/// NULL in cannot be declared required.
fn ensure_no_relaxed_nullability(
    schema: &StructType,
    declared: &DeclaredSchema,
) -> Result<(), UdfError> {
    let relaxed = |field: &&LogicalField| {
        !field.nullable && snapshot_field(schema, field).is_some_and(StructField::is_nullable)
    };
    match declared.logical_schema.iter().find(relaxed) {
        Some(field) => Err(UdfError::User(format!(
            "column '{}' of virtual table '{}' is declared non-nullable, but the Delta log \
             allows NULL in it; ALTER VIRTUAL SCHEMA ... REFRESH re-declares it",
            field.name.to_uppercase(),
            declared.table
        ))),
        None => Ok(()),
    }
}

fn disagreement(virtual_table: &str, part: String) -> UdfError {
    UdfError::User(format!(
        "the declaration of virtual table '{virtual_table}' disagrees with its Delta log: {part}; \
         run ALTER VIRTUAL SCHEMA ... REFRESH; if the error remains, correct the column metadata \
         and table properties in the catalog entry and run it again"
    ))
}

/// The snapshot field a declared field names: by its recorded physical name or field id, or by
/// its name when it records neither, because without column mapping the name is the identity.
fn snapshot_field<'s>(schema: &'s StructType, declared: &LogicalField) -> Option<&'s StructField> {
    schema
        .fields()
        .find(|field| match (&declared.physical_name, declared.field_id) {
            (Some(physical_name), _) => physical_name_of(field) == Some(physical_name),
            (None, Some(id)) => field.column_mapping_id() == Some(i64::from(id)),
            (None, None) => field.name().eq_ignore_ascii_case(&declared.name),
        })
}

fn physical_name_of(field: &StructField) -> Option<&String> {
    match field.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName) {
        Some(MetadataValue::String(physical_name)) => Some(physical_name),
        _ => None,
    }
}
