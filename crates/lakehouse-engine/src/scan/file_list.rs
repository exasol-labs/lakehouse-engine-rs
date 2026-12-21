//! A file-list leg: a Lakekeeper file table's fixed columns, and the scan source that turns the
//! assigned file entries into one row each, with a URL that reads the file. It reads no object.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{ArrayRef, RecordBatch};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::scalar::ScalarValue;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{AdlsCred, caching_client_options, redact_error_text, s3_builder};
use object_store::aws::AmazonS3;
use object_store::signer::{Method, Signer};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::scan::ObjectLocation;
use crate::scan::field_id_projection::build_logical_arrow_schema;
use crate::scan::partition_values::partition_scalar;
use crate::scan::spec::{FileListLeg, LogicalField, ScanSpec, StorageBackend};
use crate::scan::storage_ref::ResolvedScanStorage;

/// SigV4 query authentication refuses a longer `X-Amz-Expires`.
const MAX_S3_URL_SECONDS: u64 = 604_800;
const DEFAULT_S3_URL_SECONDS: u64 = 3_600;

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

/// How long an S3 URL signed at `now_ms` lives: to the vended expiry, capped at the SigV4 limit,
/// or an hour when none is stated. A credential that expires within the second signs none.
pub(crate) fn url_lifetime(leg: &FileListLeg, now_ms: u64) -> Result<Duration, UdfError> {
    let Some(expires_at_ms) = leg.url_expires_at_ms else {
        return Ok(Duration::from_secs(DEFAULT_S3_URL_SECONDS));
    };
    let seconds = expires_at_ms.saturating_sub(now_ms) / 1000;
    if seconds == 0 {
        return Err(UdfError::User(format!(
            "file table '{}': its vended storage credential has expired, so no FILE_URL can be \
             signed; run the query again",
            leg.table
        )));
    }
    Ok(Duration::from_secs(seconds.min(MAX_S3_URL_SECONDS)))
}

/// Signs each file's URL with the leg's vended credential: an S3 presigned `GET` for the one
/// object, or on ADLS the object's blob URL followed by the directory-scoped vended SAS.
pub(crate) enum FileUrlSigner {
    S3 { store: AmazonS3, lifetime: Duration },
    Adls { sas: String },
}

impl FileUrlSigner {
    pub(crate) fn new(
        storage: &StorageBackend,
        table_root: &ObjectLocation,
        leg: &FileListLeg,
        now_ms: u64,
    ) -> Result<Self, UdfError> {
        match storage {
            StorageBackend::S3(props) => {
                let bucket = table_root.store_root().host_str().unwrap_or_default();
                let store = s3_builder(props, bucket, caching_client_options())
                    .build()
                    .map_err(|error| {
                        UdfError::User(format!(
                            "file table '{}': the S3 URL signer cannot be configured: {}",
                            leg.table,
                            redact_error_text(&error.to_string(), &storage.secret_values())
                        ))
                    })?;
                Ok(Self::S3 {
                    store,
                    lifetime: url_lifetime(leg, now_ms)?,
                })
            }
            StorageBackend::Adls { cred, .. } => match cred {
                AdlsCred::Sas(sas) => Ok(Self::Adls { sas: sas.clone() }),
                AdlsCred::AccountKey(_) => Err(UdfError::User(format!(
                    "file table '{}': an ADLS FILE_URL needs a vended SAS, but the storage \
                     credential is an account key",
                    leg.table
                ))),
            },
        }
    }

    /// The error names the object, never the URL or the credential.
    pub(crate) async fn url(&self, file: &ObjectLocation) -> Result<String, UdfError> {
        match self {
            Self::S3 { store, lifetime } => store
                .signed_url(Method::GET, file.key(), *lifetime)
                .await
                .map(String::from)
                .map_err(|_| {
                    UdfError::User(format!("the URL of the file '{file}' cannot be signed"))
                }),
            Self::Adls { sas } => adls_url(file, sas),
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
    leg: &FileListLeg,
    storage: &ResolvedScanStorage,
) -> Result<(), UdfError> {
    let table_root = ObjectLocation::parse_wire(&spec.common.table_root)?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        });
    let signer = FileUrlSigner::new(storage.primary(), &table_root, leg, now_ms)?;
    let schema = build_logical_arrow_schema(&spec.common.logical_schema);
    let mut columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); schema.fields().len()];
    for entry in &spec.files {
        let file = ObjectLocation::parse_entry(&entry.path, &spec.common.table_root)?;
        let raw_path = file
            .key()
            .prefix_match(table_root.key())
            .map(|parts| {
                parts
                    .map(|part| part.as_ref().to_string())
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .unwrap_or_else(|| file.to_string());
        for (field, values) in schema.fields().iter().zip(&mut columns) {
            let name = field.name().as_str();
            let value = match name {
                FILE_PATH => ScalarValue::Utf8(Some(raw_path.clone())),
                FILE_SIZE => {
                    ScalarValue::try_from_string(entry.size.to_string(), field.data_type())
                        .map_err(|error| field_error(leg, name, &error.to_string()))?
                }
                FILE_URL => ScalarValue::Utf8(Some(signer.url(&file).await?)),
                _ => match entry.partition_values.get(name).and_then(Option::as_deref) {
                    Some(value) => partition_scalar(value, field.data_type())
                        .map_err(|error| field_error(leg, name, &error.to_string()))?,
                    None => ScalarValue::try_from(field.data_type())
                        .map_err(|error| field_error(leg, name, &error.to_string()))?,
                },
            };
            values.push(value);
        }
    }
    let arrays = columns
        .into_iter()
        .zip(schema.fields())
        .map(|(values, field)| {
            if values.is_empty() {
                Ok(arrow::array::new_empty_array(field.data_type()))
            } else {
                ScalarValue::iter_to_array(values)
            }
        })
        .collect::<Result<Vec<ArrayRef>, _>>()
        .map_err(|error| field_error(leg, "the rows", &error.to_string()))?;
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)
        .map_err(|error| field_error(leg, "the rows", &error.to_string()))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| field_error(leg, "the rows", &error.to_string()))?;
    ctx.register_table(table_name, Arc::new(table))
        .map_err(|error| UdfError::User(format!("failed to register table: {error}")))?;
    Ok(())
}

fn field_error(leg: &FileListLeg, column: &str, cause: &str) -> UdfError {
    UdfError::User(format!(
        "file table '{}': {column} cannot be built: {cause}",
        leg.table
    ))
}

#[cfg(test)]
#[path = "file_list_tests.rs"]
mod tests;
