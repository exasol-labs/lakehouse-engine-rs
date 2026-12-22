use std::sync::Arc;

use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::StorageBackend;
use object_store::ObjectStore;
use vs_expression::Expr;

use super::partition_predicate::PartitionPredicate;
use super::{
    LoadedTable, PlannedFiles, UdfFuture, column_types, hex_binary_partition_values, redacted,
};
use crate::adapter::column_notes::DeclaredSchema;
use crate::adapter::parquet_directory::{ParquetFile, ParquetListing};
use crate::scan::ObjectLocation;
use crate::scan::spec::FileEntry;

#[cfg(test)]
#[path = "parquet_directory_table_tests.rs"]
mod tests;

/// A directory's full listing, against which each reference declares its partition columns; no
/// footer is read. Serves direct-storage, Unity Catalog, and Lakekeeper Parquet tables alike.
pub(in crate::adapter::pushdown) struct ParquetDirectoryTable {
    listing: ParquetListing,
    table_root: ObjectLocation,
    /// The backend the listing was read through, which the scan reads the files through.
    storage: StorageBackend,
}

impl ParquetDirectoryTable {
    /// Errors are redacted against `storage`'s secrets, because `store` reads through it.
    pub(in crate::adapter::pushdown) async fn open(
        store: &Arc<dyn ObjectStore>,
        table_root: &ObjectLocation,
        storage: &StorageBackend,
    ) -> Result<Self, UdfError> {
        let listing = ParquetListing::list(store, table_root.key())
            .await
            .map_err(|error| redacted(error, &storage.secret_values()))?;
        Ok(Self {
            listing,
            table_root: table_root.clone(),
            storage: storage.clone(),
        })
    }
}

impl LoadedTable for ParquetDirectoryTable {
    /// Prunes files by partition-column predicates under each column's declared type; other
    /// predicates never prune (no file statistics).
    fn prune<'a>(
        &'a self,
        declared: &'a DeclaredSchema,
        filter: Option<&'a Expr>,
    ) -> UdfFuture<'a, PlannedFiles> {
        Box::pin(async move {
            let types = column_types(&declared.logical_schema);
            let predicate = PartitionPredicate::from_filter(filter, &types);
            let keep = move |values: &_| predicate.keeps(values);
            let mut files: Vec<FileEntry> = self
                .listing
                .kept_files(&declared.partition_columns, &keep)?
                .into_iter()
                .map(|file| file_entry(file, &self.table_root))
                .collect();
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
}

/// Size comes from the listing (no extra HEAD); a path outside the table root stays absolute.
pub(super) fn file_entry(file: ParquetFile, table_root: &ObjectLocation) -> FileEntry {
    let location = table_root.at(file.path);
    FileEntry {
        path: location
            .relative_to(table_root)
            .unwrap_or_else(|| location.to_wire()),
        size: file.size,
        deletes: Vec::new(),
        partition_values: file.partition_values,
    }
}
