use std::iter;
use std::sync::Arc;

use arrow::datatypes::DataType as ArrowType;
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
use super::unity_table_storage::{PropertyDistinctCounts, UnityTableStorage};
use super::{
    LoadedTable, ParquetDirectoryTable, PlannedFiles, UdfFuture, checked_storage_location,
    hex_binary_partition_values, redacted,
};
use crate::adapter::column_notes::DeclaredSchema;
use crate::adapter::parquet_directory::{FilePattern, PartitionKeepPredicate, list_location_files};
use crate::scan::spec::{DEFAULT_S3_MAX_CONNECTIONS, FileEntry, LogicalField};
use crate::scan::{ObjectLocation, build_table_root_store};
use crate::types::mapping::arrow_type_from_tag;

#[cfg(test)]
#[path = "catalog_parquet_table_tests.rs"]
mod tests;

/// The catalog is the schema authority, declared in the column notes at CREATE; files supply only
/// the listing and partition values (`glue/glue-table-planning`).
pub(in crate::adapter::pushdown) struct CatalogParquetTable {
    files: ParquetFileSource,
}

/// Where a catalog-declared Parquet table's data files and partition values come from.
enum ParquetFileSource {
    /// Unity Catalog: every `.parquet` object below the table directory, valued by its
    /// `key=value` path segments.
    TableDirectory(ParquetDirectoryTable, PropertyDistinctCounts),
    /// Glue: each registered partition's location, valued by the partition's Glue values and
    /// read through the CONNECTION's static storage. A partition's files are listed per
    /// reference, because each reference's filter keeps its own partitions, and so are the
    /// distinct counts, because each reference asks for its own columns.
    GluePartitions {
        partitions: Vec<CatalogPartition>,
        store: Arc<dyn ObjectStore>,
        table_root: ObjectLocation,
        storage: StorageBackend,
        session: Box<GlueCatalogSession>,
        ident: CatalogTableIdent,
    },
}

impl CatalogParquetTable {
    pub(in crate::adapter::pushdown) async fn from_unity(
        storage: UnityTableStorage<'_>,
    ) -> Result<Self, UdfError> {
        let distinct_counts = storage.distinct_counts();
        let (table_root, effective_storage, store) = storage.open_store().await?;
        // A Unity storage location is a URL, as the Delta kernel reads it, so its path decodes once.
        let table_root = ObjectLocation::from_url(table_root)?;
        let directory =
            ParquetDirectoryTable::open(&store, &table_root, &effective_storage).await?;
        Ok(Self {
            files: ParquetFileSource::TableDirectory(directory, distinct_counts),
        })
    }

    pub(in crate::adapter::pushdown) async fn from_glue(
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
            Ok(ParquetFileSource::GluePartitions {
                partitions,
                store,
                table_root,
                storage: storage.clone(),
                session: Box::new(session.clone()),
                ident: table.ident.clone(),
            })
        };
        let files = loaded.await.map_err(|error| redacted(error, &secrets))?;
        Ok(Self { files })
    }
}

impl ParquetFileSource {
    async fn plan(
        &self,
        partition_columns: &[String],
        keep: &PartitionKeepPredicate,
    ) -> Result<PlannedFiles, UdfError> {
        match self {
            Self::TableDirectory(directory, _) => directory.plan(partition_columns, keep),
            Self::GluePartitions {
                partitions,
                store,
                table_root,
                storage,
                ..
            } => {
                let files = plan_glue_partitions(store, table_root, partitions, keep)
                    .await
                    .map_err(|error| redacted(error, &storage.secret_values()))?;
                Ok(PlannedFiles {
                    table_root: table_root.to_wire(),
                    effective_storage: storage.clone(),
                    files,
                    name_mapping: Vec::new(),
                    row_source: crate::scan::spec::RowSource::FileContents,
                })
            }
        }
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

impl LoadedTable for CatalogParquetTable {
    /// Prunes on every partition column under its declared type; every predicate still applies
    /// above the scan.
    fn prune<'a>(
        &'a self,
        declared: &'a DeclaredSchema,
        filter: Option<&'a Expr>,
    ) -> UdfFuture<'a, PlannedFiles> {
        Box::pin(async move {
            let partition_columns = &declared.partition_columns;
            let predicate = PartitionPredicate::from_filter(
                filter,
                &partition_column_types(&declared.logical_schema, partition_columns),
            );
            let keep = move |values: &_| predicate.keeps(values);
            let mut planned = self.files.plan(partition_columns, &keep).await?;
            hex_binary_partition_values(&mut planned.files, &declared.logical_schema);
            Ok(planned)
        })
    }

    fn distinct_counts<'a>(
        &'a self,
        columns: &'a [&'a LogicalField],
    ) -> UdfFuture<'a, Vec<Option<u64>>> {
        Box::pin(async move {
            match &self.files {
                ParquetFileSource::TableDirectory(_, counts) => Ok(counts.answer(columns)),
                ParquetFileSource::GluePartitions { session, ident, .. } => {
                    let names: Vec<&str> =
                        columns.iter().map(|field| field.name.as_str()).collect();
                    session.column_distinct_counts(ident, &names).await
                }
            }
        })
    }
}

/// Typed from the logical schema's tags, exactly as the scan types each partition column.
fn partition_column_types(
    logical_schema: &[LogicalField],
    partition_columns: &[String],
) -> Vec<(String, ArrowType)> {
    logical_schema
        .iter()
        .filter(|field| partition_columns.contains(&field.name))
        .map(|field| (field.name.clone(), arrow_type_from_tag(&field.arrow_type)))
        .collect()
}
