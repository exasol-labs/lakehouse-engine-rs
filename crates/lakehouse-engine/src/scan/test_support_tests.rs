//! Scan-side builders and runners: Parquet fixture files, minimal scan and join specs, inline
//! and refusing storage backends, a host runner that executes a scan into a sink context, and a
//! direct scalar UDF invocation.

use crate::scan::field_id_projection::build_logical_arrow_schema;
use crate::scan::raw_scan::{build_scan_sql, register_files};
use crate::scan::session_config_for_spec;
use crate::scan::spec::{
    CommonScanSpec, FileEntry, JoinSpec, JoinType, LogicalField, ScanSpec, ScanStorage,
    StorageBackend, StorageProps,
};
use crate::scan::{FieldIdExprAdapterFactory, FieldIdResolution, ResolvedScanStorage};
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::common::config::ConfigOptions;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use object_store::{GetRange, ObjectMeta, ObjectStore};
use parquet::arrow::ArrowWriter;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A flat source field with no default, nested type, or physical-name mapping.
pub(crate) fn logical_field(
    field_id: Option<i32>,
    name: &str,
    arrow_type: &str,
    nullable: bool,
) -> LogicalField {
    LogicalField {
        field_id,
        name: name.to_string(),
        arrow_type: arrow_type.to_string(),
        nullable,
        initial_default: None,
        nested: None,
        physical_name: None,
    }
}

/// Drives `invoke_with_args` as DataFusion does for one batch of `rows` rows.
pub(super) fn invoke_scalar_udf(
    udf: &dyn ScalarUDFImpl,
    args: Vec<ColumnarValue>,
    rows: usize,
) -> datafusion::error::Result<ColumnarValue> {
    udf.invoke_with_args(scalar_function_args(udf, args, rows)?)
}

/// The arguments DataFusion passes a scalar function for one batch of `rows` rows.
pub(super) fn scalar_function_args(
    udf: &dyn ScalarUDFImpl,
    args: Vec<ColumnarValue>,
    rows: usize,
) -> datafusion::error::Result<ScalarFunctionArgs> {
    let arg_types: Vec<DataType> = args.iter().map(ColumnarValue::data_type).collect();
    let arg_fields = arg_types
        .iter()
        .enumerate()
        .map(|(position, data_type)| {
            Arc::new(Field::new(
                format!("arg{position}"),
                data_type.clone(),
                true,
            ))
        })
        .collect();
    let return_type = udf.return_type(&arg_types)?;
    Ok(ScalarFunctionArgs {
        arg_fields,
        args,
        number_rows: rows,
        return_field: Arc::new(Field::new(udf.name(), return_type, true)),
        config_options: Arc::new(ConfigOptions::default()),
    })
}

pub(super) fn write_parquet(path: &Path, columns: Vec<(&str, ArrayRef)>) -> String {
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), false))
            .collect::<Vec<_>>(),
    ));
    let arrays: Vec<ArrayRef> = columns.into_iter().map(|(_, array)| array).collect();
    let file = std::fs::File::create(path).expect("create parquet file");
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("arrow writer");
    let batch = RecordBatch::try_new(schema, arrays).expect("record batch");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");
    url::Url::from_file_path(path)
        .expect("absolute path")
        .to_string()
}

/// `batch` as Parquet bytes, cut into row groups of `rows_per_row_group` rows when given.
pub(super) fn parquet_bytes(batch: RecordBatch, rows_per_row_group: Option<usize>) -> Vec<u8> {
    let props = rows_per_row_group.map(|rows| {
        parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows))
            .build()
    });
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), props).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buf
}

pub(super) fn current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

pub(super) async fn run_scan(spec: &ScanSpec) -> Vec<RecordBatch> {
    try_run_scan(spec)
        .await
        .expect("scan must read the assigned files")
}

pub(super) async fn try_run_scan(spec: &ScanSpec) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new_with_config(session_config_for_spec(spec));
    register_files(&ctx, "scan_target", spec, &inline_resolved(spec))
        .await
        .expect("register_files must succeed with a logical schema");
    let sql = build_scan_sql(&ctx, "scan_target", spec)
        .await
        .expect("build_scan_sql");
    let df = ctx.sql(&sql).await.expect("plan scan SQL");
    df.collect().await
}

pub(super) fn local_file_size(file_url: &str) -> u64 {
    let path = url::Url::parse(file_url)
        .expect("valid file URL")
        .to_file_path()
        .expect("file:// URL");
    std::fs::metadata(path).expect("stat local parquet").len()
}

/// What the raw scan installs for an unpartitioned table with no name mapping.
pub(crate) fn column_binding_for(
    logical_schema: &[LogicalField],
    table_root: &str,
) -> (SchemaRef, FieldIdExprAdapterFactory) {
    let resolution = FieldIdResolution::for_logical_schema(logical_schema, &[])
        .expect("the logical schema's initial defaults reconstruct");
    (
        build_logical_arrow_schema(logical_schema),
        FieldIdExprAdapterFactory {
            resolution,
            table_root: table_root.to_string(),
        },
    )
}

pub(super) fn minimal_spec() -> ScanSpec {
    CommonScanSpec {
        storage: ScanStorage::Inline(StorageBackend::S3(StorageProps {
            endpoint: "http://localhost:9000".into(),
            region: "us-east-1".into(),
            access_key: "testkey".into(),
            secret_key: "testsecret".into(),
            allow_http: true,
            ..Default::default()
        })),
        ..Default::default()
    }
    .with_files(vec![FileEntry::new(
        "s3://test-bucket/data/part-0.parquet",
        1024,
    )])
}

pub(crate) trait WithFiles {
    fn with_files(self, files: Vec<FileEntry>) -> ScanSpec;
}

impl WithFiles for CommonScanSpec {
    fn with_files(self, files: Vec<FileEntry>) -> ScanSpec {
        ScanSpec {
            common: self,
            files,
        }
    }
}

pub(super) fn join_spec(storage: ScanStorage) -> JoinSpec {
    JoinSpec {
        table_root: String::new(),
        files: Vec::new(),
        logical_schema: Vec::new(),
        name_mapping: Vec::new(),
        join_type: JoinType::Inner,
        fact_alias: "LHS_T1".into(),
        dimension_alias: "LHS_T0".into(),
        condition: r#""LHS_T0"."D_KEY" = "LHS_T1"."F_KEY""#.into(),
        post_join_limit: None,
        post_join_order_by: Vec::new(),
        partition_columns: Vec::new(),
        storage,
    }
}

pub(super) fn inline_resolved(spec: &ScanSpec) -> ResolvedScanStorage {
    ResolvedScanStorage::from_backends(
        inline_backend(&spec.common.storage),
        spec.common
            .join
            .as_ref()
            .map(|join| inline_backend(&join.storage)),
    )
}

fn inline_backend(storage: &ScanStorage) -> StorageBackend {
    match storage {
        ScanStorage::Inline(backend) => backend.clone(),
        other => panic!("this fixture shortcut needs an inline storage value, not {other:?}"),
    }
}

pub(super) const TEST_CONNECTION: &str = "LAKEHOUSE_CATALOG_CREDS";

pub(super) fn refusing_endpoint(message: &str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let body =
        format!("<Error><Code>SignatureDoesNotMatch</Code><Message>{message}</Message></Error>");
    let resp = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let _ = std::io::Read::read(&mut s, &mut [0u8; 4096]);
            let _ = std::io::Write::write_all(&mut s, resp.as_bytes());
        }
    });
    url
}

pub(super) fn refusing_backend(endpoint: &str, secret: &str) -> StorageBackend {
    StorageBackend::S3(StorageProps {
        endpoint: endpoint.into(),
        region: "us-east-1".into(),
        access_key: "testkey".into(),
        secret_key: secret.into(),
        allow_http: true,
        ..Default::default()
    })
}

pub(super) struct SinkCtx;

impl exasol_udf_sdk::context::UdfContext for SinkCtx {
    fn input_column_count(&self) -> usize {
        0
    }
    fn get(
        &self,
        _: usize,
    ) -> Result<&exasol_udf_sdk::value::Value, exasol_udf_sdk::error::UdfError> {
        unimplemented!()
    }
    fn input_column(
        &self,
        idx: usize,
    ) -> Result<&exasol_udf_sdk::value::ColumnInfo, exasol_udf_sdk::error::UdfError> {
        Err(exasol_udf_sdk::error::UdfError::Type(format!(
            "input column {idx} out of range"
        )))
    }
    fn output_column_count(&self) -> usize {
        0
    }
    fn output_column(
        &self,
        idx: usize,
    ) -> Result<&exasol_udf_sdk::value::ColumnInfo, exasol_udf_sdk::error::UdfError> {
        Err(exasol_udf_sdk::error::UdfError::Type(format!(
            "output column {idx} out of range"
        )))
    }
    fn emit(
        &mut self,
        _: Vec<exasol_udf_sdk::value::Value>,
    ) -> Result<(), exasol_udf_sdk::error::UdfError> {
        Ok(())
    }
    fn next(&mut self) -> Result<bool, exasol_udf_sdk::error::UdfError> {
        Ok(false)
    }
    fn emit_record_batch_ffi(
        &mut self,
        _: *mut core::ffi::c_void,
        _: *mut core::ffi::c_void,
    ) -> Result<(), exasol_udf_sdk::error::UdfError> {
        Ok(())
    }
}

/// Records every forwarded data read, with its range, so a test can count storage trips per
/// object. Each read yields once while in flight, so concurrent reads overlap observably.
#[derive(Debug)]
pub(super) struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    reads: std::sync::Mutex<Vec<(String, Option<GetRange>)>>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl CountingObjectStore {
    pub(super) fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            reads: std::sync::Mutex::new(Vec::new()),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        }
    }

    pub(super) fn reads_of(&self, name: &str) -> usize {
        self.ranges_of(name).len()
    }

    pub(super) fn ranges_of(&self, name: &str) -> Vec<Option<GetRange>> {
        self.reads
            .lock()
            .unwrap()
            .iter()
            .filter(|(location, _)| location.ends_with(name))
            .map(|(_, range)| range.clone())
            .collect()
    }

    pub(super) fn total_reads(&self) -> usize {
        self.reads.lock().unwrap().len()
    }

    pub(super) fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }
}

impl std::fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if options.head {
            return self.inner.get_opts(location, options).await;
        }
        self.reads
            .lock()
            .unwrap()
            .push((location.to_string(), options.range.clone()));
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        tokio::task::yield_now().await;
        let result = self.inner.get_opts(location, options).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        result
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }
}
