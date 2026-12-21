//! A Lakekeeper file table's fixed columns, and the scan source that turns the assigned file
//! entries into one row each of their attributes, with a URL that reads the file. It reads no
//! object.

use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::DataType;
use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::ident;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{adls_builder, caching_client_options, redact_error_text, s3_builder};
use object_store::signer::{Method, Signer};

use crate::scan::ObjectLocation;
use crate::scan::field_id_projection::build_logical_arrow_schema;
use crate::scan::spec::{LogicalField, ScanSpec, StorageBackend};
use crate::scan::storage_ref::ResolvedScanStorage;

/// A URL signed with an S3 session also ends when that session expires, whichever comes first.
const URL_LIFETIME: Duration = Duration::from_secs(3_600);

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

/// The `object_store` signer of the table's storage. A SAS signs no URL, so each signature then
/// fails with `object_store`'s reason.
fn url_signer(
    storage: &StorageBackend,
    table_root: &ObjectLocation,
) -> Result<Arc<dyn Signer>, UdfError> {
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
            let builder = s3_builder(props, bucket, caching_client_options());
            Arc::new(builder.build().map_err(unconfigurable)?)
        }
        StorageBackend::Adls { cred, .. } => {
            let builder = adls_builder(root.as_str(), cred, caching_client_options());
            Arc::new(builder.build().map_err(unconfigurable)?)
        }
    })
}

/// Signs `FILE_URL` inside the query, from the entry path the raw rows hold in that column, so a
/// query that reads no `FILE_URL`, or a row a filter or `LIMIT` drops, signs nothing.
#[derive(Debug)]
struct FileUrlUdf {
    signer: Arc<dyn Signer>,
    table_root: String,
    secrets: Vec<String>,
    signature: Signature,
}

impl FileUrlUdf {
    fn new(storage: &StorageBackend, table_root: &ObjectLocation) -> Result<Self, UdfError> {
        Ok(Self {
            signer: url_signer(storage, table_root)?,
            table_root: table_root.to_wire(),
            secrets: storage
                .secret_values()
                .into_iter()
                .map(String::from)
                .collect(),
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Volatile),
        })
    }
}

impl PartialEq for FileUrlUdf {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.signer, &other.signer)
    }
}

impl Eq for FileUrlUdf {}

impl Hash for FileUrlUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.table_root.hash(state);
    }
}

impl ScalarUDFImpl for FileUrlUdf {
    fn name(&self) -> &str {
        "file_url"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Err(DataFusionError::Internal(
            "file_url runs only asynchronously".into(),
        ))
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for FileUrlUdf {
    /// The error names the object and `object_store`'s reason, never the URL or the credential.
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let paths = args.args[0].to_array(args.number_rows)?;
        let mut urls = Vec::with_capacity(paths.len());
        for path in paths.as_string::<i32>() {
            let Some(path) = path else {
                urls.push(None);
                continue;
            };
            let file = ObjectLocation::parse_entry(path, &self.table_root)
                .map_err(|error| DataFusionError::External(error.into()))?;
            let url = self
                .signer
                .signed_url(Method::GET, file.key(), URL_LIFETIME)
                .await
                .map_err(|error| {
                    let secrets: Vec<&str> = self.secrets.iter().map(String::as_str).collect();
                    DataFusionError::Execution(format!(
                        "the URL of the file '{file}' cannot be signed: {}",
                        redact_error_text(&error.to_string(), &secrets)
                    ))
                })?;
            urls.push(Some(String::from(url)));
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(urls))))
    }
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
    let file_url = AsyncScalarUDF::new(Arc::new(FileUrlUdf::new(storage.primary(), &table_root)?))
        .into_scalar_udf();
    let batch = file_rows(spec, &table_root)?;
    let columns: Vec<_> = (batch.schema().fields().iter())
        .map(|field| match field.name().as_str() {
            FILE_URL => file_url.call(vec![ident(FILE_URL)]).alias(FILE_URL),
            name => ident(name),
        })
        .collect();
    let view = ctx
        .read_batch(batch)
        .and_then(|rows| rows.select(columns))
        .map_err(|error| rows_error(&table_root, error))?
        .into_view();
    ctx.register_table(table_name, view)
        .map_err(|error| UdfError::User(format!("failed to register table: {error}")))?;
    Ok(())
}

/// One row per assigned file entry, in the spec's logical schema, with the entry path in
/// `FILE_URL` for the query to sign. Each value is cast from its text as a partition value is, so
/// a value its column's type cannot hold fails.
fn file_rows(spec: &ScanSpec, table_root: &ObjectLocation) -> Result<RecordBatch, UdfError> {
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
                FILE_URL => Some(entry.path.clone()),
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
