use super::*;
use crate::scan::ObjectLocation;
use crate::scan::spec::{FileListLeg, StorageBackend, StorageProps};
use lakehouse_catalog::AdlsCred;

const NOW_MS: u64 = 1_767_225_600_000;
const SECRET: &str = "VENDED-SECRET-KEY";

fn leg(url_expires_at_ms: Option<u64>) -> FileListLeg {
    FileListLeg {
        table: "docs.scans".into(),
        url_expires_at_ms,
    }
}

fn s3_storage() -> StorageBackend {
    StorageBackend::S3(StorageProps {
        endpoint: "http://minio:9000".into(),
        region: "us-east-1".into(),
        access_key: "VENDED-AK".into(),
        secret_key: SECRET.into(),
        session_token: Some("VENDED-SESSION-TOKEN".into()),
        path_style: true,
        allow_http: true,
    })
}

/// Scenario: An S3 FILE_URL expires with its vended credential
#[test]
fn an_s3_url_lives_until_the_vended_expiry_capped_and_defaulted() {
    let seconds = |expiry| url_lifetime(&leg(expiry), NOW_MS).map(|lifetime| lifetime.as_secs());
    assert_eq!(seconds(Some(NOW_MS + 1_800_000)).unwrap(), 1800);
    assert_eq!(
        seconds(Some(NOW_MS + 1_999)).unwrap(),
        1,
        "a partial second rounds down"
    );
    assert_eq!(
        seconds(Some(NOW_MS + 30 * 86_400_000)).unwrap(),
        604_800,
        "the SigV4 cap"
    );
    assert_eq!(seconds(None).unwrap(), 3600, "no stated expiry");
    for expired in [NOW_MS, NOW_MS - 1, NOW_MS + 999] {
        let error = seconds(Some(expired)).unwrap_err().to_string();
        assert!(
            error.contains("docs.scans") && error.contains("expired"),
            "{expired}: {error}"
        );
    }
}

/// Scenario: FILE_URL and the pushdown SQL never expose a signing secret
#[tokio::test]
async fn an_s3_url_is_a_presigned_get_of_the_one_object_encoded_once() {
    let root = ObjectLocation::from_raw("s3://bucket/docs/scans").unwrap();
    let signer = FileUrlSigner::new(&s3_storage(), &root, &leg(Some(NOW_MS + 1_800_000)), NOW_MS)
        .expect("an S3 signer builds");
    let file = ObjectLocation::from_raw("s3://bucket/docs/scans/sub/my scan#1 é.pdf").unwrap();

    let url = signer.url(&file).await.expect("the URL signs");

    let parsed = url::Url::parse(&url).unwrap();
    assert_eq!(parsed.host_str(), Some("minio"));
    assert_eq!(
        parsed.path(),
        "/bucket/docs/scans/sub/my%20scan%231%20%C3%A9.pdf"
    );
    let query: std::collections::HashMap<_, _> = parsed.query_pairs().into_owned().collect();
    assert_eq!(query["X-Amz-Expires"], "1800");
    assert_eq!(query["X-Amz-Security-Token"], "VENDED-SESSION-TOKEN");
    assert!(query["X-Amz-Credential"].starts_with("VENDED-AK/"));
    assert!(query.contains_key("X-Amz-Signature"));
    assert!(!url.contains(SECRET), "{url}");
}

/// Scenario: An ADLS file table's URL carries the vended SAS
#[tokio::test]
async fn an_adls_url_is_the_blob_url_of_the_object_with_the_vended_sas() {
    let storage = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: AdlsCred::Sas("sv=2023-11-03&sr=d&sp=rl&sig=abc%3D".into()),
    };
    let root = ObjectLocation::from_raw("abfss://fs@acct.dfs.core.windows.net/docs").unwrap();
    let signer = FileUrlSigner::new(&storage, &root, &leg(None), NOW_MS).expect("ADLS builds");
    let file = ObjectLocation::from_raw(
        "abfss://fs@acct.dfs.core.windows.net/docs/scans/2026/my scan#1 é.pdf",
    )
    .unwrap();

    assert_eq!(
        signer.url(&file).await.unwrap(),
        "https://acct.blob.core.windows.net/fs/docs/scans/2026/my%20scan%231%20%C3%A9.pdf\
         ?sv=2023-11-03&sr=d&sp=rl&sig=abc%3D"
    );
}

/// Scenario: An ADLS file table whose SAS permits writes is refused
#[test]
fn an_adls_signer_needs_a_sas() {
    let storage = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: AdlsCred::AccountKey("ACCOUNT-KEY".into()),
    };
    let root = ObjectLocation::from_raw("abfss://fs@acct.dfs.core.windows.net/docs").unwrap();
    let Err(error) = FileUrlSigner::new(&storage, &root, &leg(None), NOW_MS) else {
        panic!("an account key signs no FILE_URL");
    };
    let error = error.to_string();
    assert!(
        error.contains("docs.scans") && !error.contains("ACCOUNT-KEY"),
        "{error}"
    );
}

/// Scenario: A file table returns one row per file with a URL that reads it
#[tokio::test]
async fn each_assigned_file_is_one_row_with_its_raw_path_and_a_url() {
    use crate::scan::spec::{CommonScanSpec, FileEntry, ScanSpec};
    use crate::scan::storage_ref::ResolvedScanStorage;
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::context::SessionContext;
    use std::collections::BTreeMap;

    let entry = |path: &str, size, modified: &str, media: &str| FileEntry {
        path: path.into(),
        size,
        deletes: Vec::new(),
        partition_values: BTreeMap::from([
            (LAST_MODIFIED.to_string(), Some(modified.to_string())),
            (CONTENT_TYPE.to_string(), Some(media.to_string())),
        ]),
    };
    let leg = leg(None);
    let spec = ScanSpec {
        common: CommonScanSpec {
            table_root: "s3://bucket/docs/scans".into(),
            logical_schema: file_table_fields()
                .into_iter()
                .map(|(field, _)| field)
                .collect(),
            partition_columns: vec![LAST_MODIFIED.into(), CONTENT_TYPE.into()],
            file_list: Some(leg.clone()),
            ..CommonScanSpec::default()
        },
        files: vec![
            entry(
                "a.pdf",
                2_500_000,
                "2026-12-01T10:00:00.123456",
                "application/pdf",
            ),
            entry("empty.txt", 0, "2026-12-02T00:00:00.000000", "text/plain"),
            entry(
                "sub/my%20scan%231%20%C3%A9.pdf",
                4,
                "2026-12-03T00:00:00.000000",
                "application/pdf",
            ),
        ],
    };
    let ctx = SessionContext::new();
    let storage = ResolvedScanStorage::from_backends(s3_storage(), None);

    register_file_rows(&ctx, "t", &spec, &leg, &storage)
        .await
        .expect("the rows register without reading an object");

    let rows = ctx
        .sql(r#"SELECT "FILE_PATH", "FILE_SIZE", "LAST_MODIFIED", "CONTENT_TYPE" FROM t"#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let text = pretty_format_batches(&rows).unwrap().to_string();
    for row in [
        "| a.pdf               | 2500000   | 2026-12-01T10:00:00.123456 | application/pdf |",
        "| empty.txt           | 0         | 2026-12-02T00:00:00        | text/plain      |",
        "| sub/my scan#1 é.pdf | 4         | 2026-12-03T00:00:00        | application/pdf |",
    ] {
        assert!(text.contains(row), "{row}\n{text}");
    }
    let urls = ctx
        .sql(r#"SELECT "FILE_URL" FROM t ORDER BY "FILE_PATH""#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let urls = pretty_format_batches(&urls).unwrap().to_string();
    assert!(
        urls.contains("http://minio:9000/bucket/docs/scans/a.pdf?"),
        "{urls}"
    );
    assert!(
        urls.contains("/bucket/docs/scans/sub/my%20scan%231%20%C3%A9.pdf?"),
        "the key is encoded exactly once: {urls}"
    );
    assert!(!urls.contains(SECRET), "{urls}");
}
