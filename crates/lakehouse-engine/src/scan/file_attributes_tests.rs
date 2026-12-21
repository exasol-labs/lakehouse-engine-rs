use super::*;
use crate::scan::raw_scan::SCAN_TARGET;
use crate::scan::source::ScanSource;
use crate::scan::spec::{CommonScanSpec, FileEntry, RowSource, ScanStorage, StorageProps};
use crate::scan::test_support::{WithFiles, inline_resolved};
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

/// Registers the spec's file rows as the scan does and runs `sql` over them.
async fn query(spec: &ScanSpec, sql: &str) -> DfResult<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    ScanSource::register(&ctx, spec, &inline_resolved(spec))
        .await
        .expect("the file rows register without reading an object");
    ctx.sql(&sql.replace("{t}", SCAN_TARGET))
        .await?
        .collect()
        .await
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

#[tokio::test]
async fn a_queried_file_url_is_a_presigned_get_of_each_kept_row_only() {
    let spec = scans_spec(TABLE_ROOT, s3_storage());

    let batches = query(
        &spec,
        r#"SELECT "FILE_URL" FROM {t} WHERE "FILE_PATH" = 'sub/my scan#1 é.pdf'"#,
    )
    .await
    .expect("an S3 key signs a URL without a request");

    let urls = column(&batches, FILE_URL);
    assert_eq!(urls.len(), 1, "{urls:?}");
    let url = &urls[0];
    assert!(
        url.starts_with("http://minio:9000/bucket/docs/scans/sub/my%20scan%231%20%C3%A9.pdf?"),
        "{url}"
    );
    for part in [
        "X-Amz-Credential=AKIDEXAMPLE",
        "X-Amz-Expires=3600",
        "X-Amz-Signature=",
    ] {
        assert!(url.contains(part), "{part} in {url}");
    }
    assert!(!url.contains("s3cr3t-key"), "{url}");
}

#[tokio::test]
async fn a_sas_signs_no_file_url_and_leaves_the_other_columns_readable() {
    let sas = "sv=2024-11-04&sr=d&sp=rl&sig=c2FzLXNpZ25hdHVyZQ";
    let spec = scans_spec(
        "abfss://scans@acct.dfs.core.windows.net/docs/scans",
        StorageBackend::Adls {
            account_name: "acct".into(),
            cred: AdlsCred::Sas(sas.into()),
        },
    );

    let paths = query(&spec, r#"SELECT "FILE_PATH" FROM {t}"#)
        .await
        .expect("a query without FILE_URL signs nothing");
    assert_eq!(column(&paths, FILE_PATH), ["a.pdf", "sub/my scan#1 é.pdf"]);

    let message = query(&spec, r#"SELECT "FILE_URL" FROM {t} LIMIT 1"#)
        .await
        .expect_err("a SAS signs no other SAS")
        .to_string();
    assert!(message.contains("the URL of the file '"), "{message}");
    assert!(message.contains("cannot be signed"), "{message}");
    assert!(!message.contains("c2FzLXNpZ25hdHVyZQ"), "{message}");
}
