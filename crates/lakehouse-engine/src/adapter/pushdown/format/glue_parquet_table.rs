use std::iter;
use std::sync::Arc;

use exasol_udf_sdk::error::UdfError;
use futures::{StreamExt, TryStreamExt, stream};
use lakehouse_catalog::{
    CatalogPartition, CatalogTable, CatalogTableIdent, GlueCatalogSession, PartitionFormat,
    StorageBackend,
};
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use vs_expression::Expr;

use super::parquet_directory_table::file_entry;
use super::partition_predicate::PartitionPredicate;
use super::{
    LoadedTable, PlannedFiles, UdfFuture, checked_storage_location, column_types,
    hex_binary_partition_values, redacted,
};
use crate::adapter::column_notes::DeclaredSchema;
use crate::adapter::parquet_directory::{FilePattern, PartitionKeepPredicate, list_location_files};
use crate::scan::spec::{DEFAULT_S3_MAX_CONNECTIONS, FileEntry, LogicalField};
use crate::scan::{ObjectLocation, build_table_root_store};

#[cfg(test)]
#[path = "glue_parquet_table_tests.rs"]
mod tests;

/// Glue is the schema authority, declared in the column notes at CREATE; files supply only the
/// listing (`glue/glue-table-planning`). Each registered partition's location is valued by the
/// partition's Glue values and read through the CONNECTION's static storage. A partition's files
/// are listed per reference, because each reference's filter keeps its own partitions, and so are
/// the distinct counts, because each reference asks for its own columns.
pub(in crate::adapter::pushdown) struct GlueParquetTable {
    partitions: Vec<CatalogPartition>,
    store: Arc<dyn ObjectStore>,
    table_root: ObjectLocation,
    storage: StorageBackend,
    session: GlueCatalogSession,
    ident: CatalogTableIdent,
}

impl GlueParquetTable {
    pub(in crate::adapter::pushdown) async fn open(
        session: &GlueCatalogSession,
        table: &CatalogTable,
        storage: &StorageBackend,
    ) -> Result<Self, UdfError> {
        let location = checked_storage_location(table, "Glue")?;
        let secrets = storage.secret_values();
        let loaded = async {
            let table_root = glue_location(location)?;
            let partitions = session.partitions(table).await?;
            let store = build_table_root_store(
                storage,
                table_root.store_root().as_str(),
                DEFAULT_S3_MAX_CONNECTIONS,
                &secrets,
            )?;
            Ok(Self {
                partitions,
                store,
                table_root,
                storage: storage.clone(),
                session: session.clone(),
                ident: table.ident.clone(),
            })
        };
        loaded.await.map_err(|error| redacted(error, &secrets))
    }
}

/// A Glue location names its key raw, and `s3a` reads as `s3` so every file of the table
/// addresses one store.
fn glue_location(location: &str) -> Result<ObjectLocation, UdfError> {
    let (scheme, rest) = location.split_once("://").unwrap_or(("", location));
    if rest.starts_with('/') {
        return Err(UdfError::User(format!(
            "invalid storage location '{location}': it names no bucket"
        )));
    }
    if scheme.eq_ignore_ascii_case("s3a") {
        return ObjectLocation::from_raw(&format!("s3://{rest}"));
    }
    ObjectLocation::from_raw(location)
}

/// Only direct children are listed, so a nested partition location is never read twice. Values
/// are Glue's, never parsed from the path; a file outside `table_prefix` keeps an absolute path.
async fn plan_glue_partitions(
    store: &Arc<dyn ObjectStore>,
    table_root: &ObjectLocation,
    partitions: &[CatalogPartition],
    keep: &PartitionKeepPredicate,
) -> Result<Vec<FileEntry>, UdfError> {
    let kept = partitions
        .iter()
        .filter(|partition| keep(&partition.values))
        .map(|partition| {
            Ok((
                readable_partition_prefix(partition, table_root)?,
                partition.values.clone(),
            ))
        })
        .collect::<Result<Vec<_>, UdfError>>()?;

    let mut files: Vec<FileEntry> = stream::iter(kept)
        .map(|(prefix, values)| async move {
            let listed = list_location_files(store, &prefix, FilePattern::AnyDirectChild).await?;
            let count = listed.len();
            Ok::<_, UdfError>(
                listed
                    .into_iter()
                    .zip(iter::repeat_n(values, count))
                    .map(|(file, values)| {
                        file_entry(file.with_partition_values(values), table_root)
                    })
                    .collect::<Vec<_>>(),
            )
        })
        .buffer_unordered(DEFAULT_S3_MAX_CONNECTIONS)
        .try_concat()
        .await?;
    files.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(files)
}

/// A kept partition this reader cannot read faithfully fails the query: skipping it would return
/// wrong rows.
fn readable_partition_prefix(
    partition: &CatalogPartition,
    table_root: &ObjectLocation,
) -> Result<StorePath, UdfError> {
    let refused = |cause: String| {
        let values = partition
            .values
            .iter()
            .map(|(key, value)| format!("{key}={}", value.as_deref().unwrap_or("NULL")))
            .collect::<Vec<_>>()
            .join(", ");
        UdfError::User(format!(
            "Glue partition ({values}) at '{}' cannot be read: {cause}; skipping it would \
             return wrong rows",
            partition.location
        ))
    };
    if let PartitionFormat::Unsupported { input_format } = &partition.format {
        return Err(refused(format!(
            "its input format '{input_format}' is not Parquet"
        )));
    }
    let location = glue_location(&partition.location)?;
    if location.store_root() != table_root.store_root() {
        return Err(refused(format!(
            "its bucket '{}' is not the table's bucket '{}'",
            location.store_root(),
            table_root.store_root()
        )));
    }
    Ok(location.key().clone())
}

impl LoadedTable for GlueParquetTable {
    /// Prunes on every partition column under its declared type; every predicate still applies
    /// above the scan.
    fn prune<'a>(
        &'a self,
        declared: &'a DeclaredSchema,
        filter: Option<&'a Expr>,
    ) -> UdfFuture<'a, PlannedFiles> {
        Box::pin(async move {
            let types = column_types(&declared.logical_schema);
            let predicate = PartitionPredicate::from_filter(filter, &types);
            let keep = move |values: &_| predicate.keeps(values);
            let mut files =
                plan_glue_partitions(&self.store, &self.table_root, &self.partitions, &keep)
                    .await
                    .map_err(|error| redacted(error, &self.storage.secret_values()))?;
            hex_binary_partition_values(&mut files, &declared.logical_schema);
            Ok(PlannedFiles {
                files,
                effective_storage: self.storage.clone(),
                table_root: self.table_root.to_wire(),
                name_mapping: Vec::new(),
                row_source: crate::scan::spec::RowSource::FileContents,
            })
        })
    }

    fn distinct_counts<'a>(
        &'a self,
        columns: &'a [&'a LogicalField],
    ) -> UdfFuture<'a, Vec<Option<u64>>> {
        Box::pin(async move {
            let names: Vec<&str> = columns.iter().map(|field| field.name.as_str()).collect();
            self.session
                .column_distinct_counts(&self.ident, &names)
                .await
        })
    }
}
