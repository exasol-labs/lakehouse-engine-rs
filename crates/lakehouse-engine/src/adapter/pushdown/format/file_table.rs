use std::collections::BTreeMap;
use std::sync::Arc;

use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{AdlsCred, StorageBackend};
use object_store::ObjectStore;
use vs_expression::Expr;

use super::partition_predicate::PartitionPredicate;
use super::{LoadedTable, PlannedFiles, UdfFuture, column_types, redacted};
use crate::adapter::column_notes::DeclaredSchema;
use crate::adapter::parquet_directory::{FilePattern, ListedFile, list_location_files};
use crate::scan::ObjectLocation;
use crate::scan::file_attributes::{CONTENT_TYPE, FILE_PATH, FILE_SIZE, LAST_MODIFIED};
use crate::scan::spec::{FileEntry, RowSource};

#[cfg(test)]
#[path = "file_table_tests.rs"]
mod tests;

/// A file table's full listing: every file under its base location is one row, and a reference's
/// filter on the file attributes drops files before they are sharded. No file is read.
pub(in crate::adapter::pushdown) struct FileTable {
    files: Vec<FileAttributes>,
    table_root: ObjectLocation,
    storage: StorageBackend,
}

/// One listed file and the attribute values a filter compares, keyed by column name.
struct FileAttributes {
    entry: FileEntry,
    values: BTreeMap<String, Option<String>>,
}

impl FileTable {
    /// Errors are redacted against `storage`'s secrets, because `store` reads through it.
    pub(in crate::adapter::pushdown) async fn open(
        store: &Arc<dyn ObjectStore>,
        table_root: &ObjectLocation,
        storage: &StorageBackend,
    ) -> Result<Self, UdfError> {
        let listed = list_location_files(store, table_root.key(), FilePattern::AnyFileAtAnyDepth)
            .await
            .map_err(|error| redacted(error, &storage.secret_values()))?;
        Ok(Self {
            files: listed
                .into_iter()
                .filter_map(|file| FileAttributes::of(file, table_root))
                .collect(),
            table_root: table_root.clone(),
            storage: storage.clone(),
        })
    }
}

impl FileAttributes {
    /// `None` for an object outside the table root, which the listing never returns.
    fn of(file: ListedFile, table_root: &ObjectLocation) -> Option<Self> {
        let location = table_root.at(file.path);
        let raw_path = location.raw_relative_to(table_root)?;
        let last_modified = file
            .last_modified
            .naive_utc()
            .format("%Y-%m-%dT%H:%M:%S%.6f");
        let partition_values = BTreeMap::from([
            (LAST_MODIFIED.to_string(), Some(last_modified.to_string())),
            (
                CONTENT_TYPE.to_string(),
                Some(content_type(&raw_path).to_string()),
            ),
        ]);
        let mut values = partition_values.clone();
        values.insert(FILE_PATH.to_string(), Some(raw_path));
        values.insert(FILE_SIZE.to_string(), Some(file.size.to_string()));
        let entry = FileEntry::with_partition_values(
            location.relative_to(table_root)?,
            file.size,
            partition_values,
        );
        Some(Self { entry, values })
    }
}

impl LoadedTable for FileTable {
    fn row_filter_refusal(&self) -> Option<&'static str> {
        // An account key signs one URL per file, which a row filter limits as it limits S3.
        let sas = matches!(
            self.storage,
            StorageBackend::Adls {
                cred: AdlsCred::Sas(_),
                ..
            }
        );
        sas.then_some(
            "an ADLS FILE_URL carries a SAS for the table's whole base location, so a row filter \
             cannot limit which files it reads",
        )
    }

    /// A conjunct over `FILE_URL` names no attribute value, so it keeps every file.
    fn prune<'a>(
        &'a self,
        declared: &'a DeclaredSchema,
        filter: Option<&'a Expr>,
    ) -> UdfFuture<'a, PlannedFiles> {
        Box::pin(async move {
            let types = column_types(&declared.logical_schema);
            let predicate = PartitionPredicate::from_filter(filter, &types);
            Ok(PlannedFiles {
                files: self
                    .files
                    .iter()
                    .filter(|file| predicate.keeps(&file.values))
                    .map(|file| file.entry.clone())
                    .collect(),
                effective_storage: self.storage.clone(),
                table_root: self.table_root.to_wire(),
                name_mapping: Vec::new(),
                row_source: RowSource::FileAttributes,
            })
        })
    }
}

/// The media type of `path`'s extension, compared without regard to case; no byte is read.
pub(super) fn content_type(path: &str) -> &'static str {
    let name = path.rsplit('/').next().unwrap_or(path);
    let extension = match name.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() => extension.to_ascii_lowercase(),
        _ => String::new(),
    };
    match extension.as_str() {
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "tif" | "tiff" => "image/tiff",
        "bmp" => "image/bmp",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "txt" => "text/plain",
        "csv" => "text/csv",
        "md" => "text/markdown",
        "html" | "htm" => "text/html",
        "xml" => "application/xml",
        "json" => "application/json",
        "yaml" | "yml" => "application/yaml",
        "rtf" => "application/rtf",
        "doc" => "application/msword",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xls" => "application/vnd.ms-excel",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "ppt" => "application/vnd.ms-powerpoint",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "eml" => "message/rfc822",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "mp4" => "video/mp4",
        "mov" => "video/quicktime",
        _ => "application/octet-stream",
    }
}
