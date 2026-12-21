//! A Lakekeeper file table's fixed columns, and the scan source that turns the assigned file
//! entries into one row each of their attributes, with a URL that reads the file. It reads no
//! object.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use arrow::compute::{CastOptions, cast_with_options};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{
    AdlsCred, adls_builder, caching_client_options, redact_error_text, s3_builder,
};
use object_store::signer::{Method, Signer};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::scan::ObjectLocation;
use crate::scan::field_id_projection::build_logical_arrow_schema;
use crate::scan::spec::{LogicalField, ScanSpec, StorageBackend};
use crate::scan::storage_ref::ResolvedScanStorage;

/// A URL signed with an S3 session also ends when that session expires, whichever comes first.
const URL_LIFETIME: Duration = Duration::from_secs(3_600);

/// Each key segment escaped for a URL path; the unreserved characters stay.
const URL_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

pub(crate) const FILE_PATH: &str = "FILE_PATH";
pub(crate) const FILE_SIZE: &str = "FILE_SIZE";
pub(crate) const LAST_MODIFIED: &str = "LAST_MODIFIED";
pub(crate) const CONTENT_TYPE: &str = "CONTENT_TYPE";
pub(crate) const FILE_URL: &str = "FILE_URL";

/// The file table's columns in declaration order, each with its partition position: the two
/// attributes the listing fills travel as partition values, the scan derives the other three.
pub(crate) fn file_table_fields() -> [(LogicalField, Option<usize>); 5] {
    let field = |name: &str, arrow_type: &str| LogicalField {
        field_id: None,
        name: name.to_string(),
        arrow_type: arrow_type.to_string(),
        nullable: false,
        initial_default: None,
        nested: None,
        physical_name: None,
    };
    [
        (field(FILE_PATH, "utf8"), None),
        (field(FILE_SIZE, "decimal128(18,0)"), None),
        (field(LAST_MODIFIED, "timestamp_us"), Some(0)),
        (field(CONTENT_TYPE, "utf8"), Some(1)),
        (field(FILE_URL, "utf8"), None),
    ]
}

/// Signs each file's URL with the table's storage credential: a presigned `GET` for the one
/// object, signed by the S3 keys or the ADLS account key. A SAS can sign no other SAS, so an
/// ADLS table read with one gets the object's blob URL followed by that SAS.
enum FileUrlSigner {
    PerObject(Box<dyn Signer>),
    AdlsSas { sas: String },
}

impl FileUrlSigner {
    fn new(storage: &StorageBackend, table_root: &ObjectLocation) -> Result<Self, UdfError> {
        let unconfigurable = |error: object_store::Error| {
            UdfError::User(format!(
                "file table at '{table_root}': the URL signer cannot be configured: {}",
                redact_error_text(&error.to_string(), &storage.secret_values())
            ))
        };
        let root = table_root.store_root();
        Ok(match storage {
            StorageBackend::S3(props) => {
                let bucket = root.host_str().unwrap_or_default();
                let options = caching_client_options();
                Self::PerObject(Box::new(
                    s3_builder(props, bucket, options)
                        .build()
                        .map_err(unconfigurable)?,
                ))
            }
            StorageBackend::Adls {
                cred: AdlsCred::Sas(sas),
                ..
            } => Self::AdlsSas { sas: sas.clone() },
            StorageBackend::Adls { cred, .. } => {
                let options = caching_client_options();
                Self::PerObject(Box::new(
                    adls_builder(root.as_str(), cred, options)
                        .build()
                        .map_err(unconfigurable)?,
                ))
            }
        })
    }

    /// The error names the object, never the URL or the credential.
    async fn url(&self, file: &ObjectLocation) -> Result<String, UdfError> {
        match self {
            Self::PerObject(signer) => signer
                .signed_url(Method::GET, file.key(), URL_LIFETIME)
                .await
                .map(String::from)
                .map_err(|_| {
                    UdfError::User(format!("the URL of the file '{file}' cannot be signed"))
                }),
            Self::AdlsSas { sas } => adls_url(file, sas),
        }
    }
}

/// `abfss://<filesystem>@<account>.dfs.<suffix>/<key>` becomes
/// `https://<account>.blob.<suffix>/<filesystem>/<key>?<sas>`, the address the ADLS reader reads.
fn adls_url(file: &ObjectLocation, sas: &str) -> Result<String, UdfError> {
    let root = file.store_root();
    let malformed = || {
        UdfError::User(format!(
            "the ADLS location of the file '{file}' names no <filesystem>@<account>.<service> \
             address"
        ))
    };
    let filesystem = Some(root.username())
        .filter(|name| !name.is_empty())
        .ok_or_else(malformed)?;
    let host = root.host_str().ok_or_else(malformed)?;
    let mut labels = host.splitn(3, '.');
    let (Some(account), Some(_service), Some(suffix)) =
        (labels.next(), labels.next(), labels.next())
    else {
        return Err(malformed());
    };
    let key: Vec<String> = file
        .key()
        .parts()
        .map(|part| utf8_percent_encode(part.as_ref(), URL_SEGMENT).to_string())
        .collect();
    Ok(format!(
        "https://{account}.blob.{suffix}/{filesystem}/{}?{}",
        key.join("/"),
        sas.trim_start_matches('?')
    ))
}

/// Registers `table_name` as one row per assigned file entry: the raw key below the table root,
/// the size, the partition values the listing recorded, and a URL. No object is read.
pub(super) async fn register_file_rows(
    ctx: &SessionContext,
    table_name: &str,
    spec: &ScanSpec,
    storage: &ResolvedScanStorage,
) -> Result<(), UdfError> {
    let table_root = ObjectLocation::parse_wire(&spec.common.table_root)?;
    let signer = FileUrlSigner::new(storage.primary(), &table_root)?;
    let batch = file_rows(spec, &table_root, &signer).await?;
    let table = MemTable::try_new(batch.schema(), vec![vec![batch]])
        .map_err(|error| rows_error(&table_root, error))?;
    ctx.register_table(table_name, Arc::new(table))
        .map_err(|error| UdfError::User(format!("failed to register table: {error}")))?;
    Ok(())
}

/// One row per assigned file entry, in the spec's logical schema. Each value is cast from its
/// text as a partition value is, so a value its column's type cannot hold fails.
async fn file_rows(
    spec: &ScanSpec,
    table_root: &ObjectLocation,
    signer: &FileUrlSigner,
) -> Result<RecordBatch, UdfError> {
    let schema = build_logical_arrow_schema(&spec.common.logical_schema);
    let mut columns: Vec<Vec<Option<String>>> = vec![Vec::new(); schema.fields().len()];
    for entry in &spec.files {
        let file = ObjectLocation::parse_entry(&entry.path, &spec.common.table_root)?;
        for (field, values) in schema.fields().iter().zip(&mut columns) {
            values.push(match field.name().as_str() {
                FILE_PATH => Some(
                    file.raw_relative_to(table_root)
                        .unwrap_or_else(|| file.to_string()),
                ),
                FILE_SIZE => Some(entry.size.to_string()),
                FILE_URL => Some(signer.url(&file).await?),
                name => entry.partition_values.get(name).cloned().flatten(),
            });
        }
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    columns
        .into_iter()
        .zip(schema.fields())
        .map(|(values, field)| {
            cast_with_options(&StringArray::from(values), field.data_type(), &options)
        })
        .collect::<Result<Vec<ArrayRef>, _>>()
        .and_then(|arrays| RecordBatch::try_new(schema, arrays))
        .map_err(|error| rows_error(table_root, error))
}

fn rows_error(table_root: &ObjectLocation, cause: impl std::fmt::Display) -> UdfError {
    UdfError::User(format!(
        "file table at '{table_root}': the rows cannot be built: {cause}"
    ))
}

#[cfg(test)]
#[path = "file_attributes_tests.rs"]
mod tests;
