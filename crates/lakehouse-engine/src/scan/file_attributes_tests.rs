use super::*;
use crate::scan::spec::{CommonScanSpec, FileEntry, RowSource, ScanStorage, StorageProps};
use crate::scan::test_support::{WithFiles, scalar_function_args};
use arrow::util::display::array_value_to_string;
use lakehouse_catalog::AdlsCred;

const TABLE_ROOT: &str = "s3://bucket/docs/scans";
const NESTED_ENTRY: &str = "sub/my%20scan%231%20%C3%A9.pdf";

fn scans_spec(table_root: &str, storage: StorageBackend) -> ScanSpec {
    let entry = |path: &str, size, modified: &str| {
        let values = [(LAST_MODIFIED, modified), (CONTENT_TYPE, "application/pdf")];
        let values = values.map(|(name, value)| (name.to_string(), Some(value.to_string())));
        FileEntry::with_partition_values(path, size, values.into())
    };
    CommonScanSpec {
        table_root: table_root.into(),
        logical_schema: file_table_fields().map(|(field, _)| field).into(),
        partition_columns: vec![LAST_MODIFIED.into(), CONTENT_TYPE.into()],
        row_source: RowSource::FileAttributes,
        storage: ScanStorage::Inline(storage),
        ..CommonScanSpec::default()
    }
    .with_files(vec![
        entry("a.pdf", 2_500_000, "2026-12-01T10:00:00.123456"),
        entry(NESTED_ENTRY, 4, "2026-12-03T00:00:00.000000"),
    ])
}

fn s3_storage() -> StorageBackend {
    StorageBackend::S3(StorageProps {
        endpoint: "http://minio:9000".into(),
        region: "us-east-1".into(),
        access_key: "AKIDEXAMPLE".into(),
        secret_key: "s3cr3t-key".into(),
        allow_http: true,
        ..Default::default()
    })
}

fn column(batches: &[RecordBatch], name: &str) -> Vec<String> {
    batches
        .iter()
        .flat_map(|batch| {
            let array = batch.column_by_name(name).expect(name);
            (0..batch.num_rows()).map(|row| array_value_to_string(array, row).unwrap())
        })
        .collect()
}

#[test]
fn each_assigned_file_is_one_row_with_its_raw_path_and_its_entry_path_to_sign() {
    let spec = scans_spec(TABLE_ROOT, s3_storage());
    let root = ObjectLocation::parse_wire(TABLE_ROOT).unwrap();

    let batch = file_rows(&spec, &root).expect("the rows build without reading an object");

    let batches = [batch];
    assert_eq!(
        column(&batches, FILE_PATH),
        ["a.pdf", "sub/my scan#1 é.pdf"]
    );
    assert_eq!(column(&batches, FILE_SIZE), ["2500000", "4"]);
    assert_eq!(
        column(&batches, LAST_MODIFIED),
        ["2026-12-01T10:00:00.123456", "2026-12-03T00:00:00"]
    );
    assert_eq!(
        column(&batches, CONTENT_TYPE),
        ["application/pdf", "application/pdf"]
    );
    assert_eq!(
        column(&batches, FILE_URL),
        ["a.pdf", NESTED_ENTRY],
        "the query signs the entry path"
    );
}

fn file_urls(
    storage: StorageBackend,
    table_root: &str,
    entries: Vec<Option<&str>>,
) -> DfResult<Vec<Option<String>>> {
    let root = ObjectLocation::parse_wire(table_root).unwrap();
    let udf = FileUrlUdf::new(&storage, &root).expect("the signer configures offline");
    let rows = entries.len();
    let paths = ColumnarValue::Array(Arc::new(StringArray::from(entries)));
    let args = scalar_function_args(&udf, vec![paths], rows)?;
    let urls = futures::executor::block_on(udf.invoke_async_with_args(args))?;
    let urls = urls.to_array(rows)?;
    Ok(urls
        .as_string::<i32>()
        .iter()
        .map(|url| url.map(String::from))
        .collect())
}

#[test]
fn a_file_url_is_a_presigned_get_of_the_entrys_raw_key() {
    let urls = file_urls(s3_storage(), TABLE_ROOT, vec![Some(NESTED_ENTRY), None])
        .expect("an S3 key signs offline");

    let [Some(url), None] = urls.as_slice() else {
        panic!("one URL and a NULL for the NULL path: {urls:?}");
    };
    assert!(
        url.starts_with("http://minio:9000/bucket/docs/scans/sub/my%20scan%231%20%C3%A9.pdf?"),
        "the entry decodes once to the key, which the URL escapes once: {url}"
    );
    for part in ["X-Amz-Credential=AKIDEXAMPLE", "X-Amz-Expires=3600"] {
        assert!(url.contains(part), "{part} in {url}");
    }
    assert!(!url.contains("s3cr3t-key"), "{url}");
}

#[test]
fn a_sas_signs_no_file_url_and_the_error_names_the_file_but_not_the_sas() {
    let storage = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: AdlsCred::Sas("sv=2024-11-04&sr=d&sp=rl&sig=c2FzLXNpZ25hdHVyZQ".into()),
    };

    let message = file_urls(
        storage,
        "abfss://scans@acct.dfs.core.windows.net/docs/scans",
        vec![Some("a.pdf")],
    )
    .expect_err("a SAS signs no other SAS")
    .to_string();

    assert!(message.contains("the URL of the file '"), "{message}");
    assert!(
        message.contains("docs/scans/a.pdf' cannot be signed"),
        "{message}"
    );
    assert!(!message.contains("c2FzLXNpZ25hdHVyZQ"), "{message}");
}

#[test]
fn an_unusable_account_key_fails_the_signer_naming_the_table_but_not_the_key() {
    let storage = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: AdlsCred::AccountKey("not base64!".into()),
    };
    let root = ObjectLocation::parse_wire("abfss://scans@acct.dfs.core.windows.net/docs").unwrap();

    let Err(UdfError::User(message)) = FileUrlUdf::new(&storage, &root) else {
        panic!("a key that is no base64 configures no signer");
    };

    assert!(
        message.contains("the URL signer cannot be configured"),
        "{message}"
    );
    assert!(
        message.contains("scans@acct.dfs.core.windows.net/docs"),
        "{message}"
    );
    assert!(!message.contains("not base64!"), "{message}");
}

#[test]
fn a_listed_value_its_column_cannot_hold_fails_the_rows() {
    let mut spec = scans_spec(TABLE_ROOT, s3_storage());
    spec.files[0]
        .partition_values
        .insert(LAST_MODIFIED.into(), Some("yesterday".into()));
    let root = ObjectLocation::parse_wire(TABLE_ROOT).unwrap();

    let Err(UdfError::User(message)) = file_rows(&spec, &root) else {
        panic!("'yesterday' is no timestamp");
    };

    assert!(message.contains("the rows cannot be built"), "{message}");
    assert!(message.contains("yesterday"), "{message}");
}
