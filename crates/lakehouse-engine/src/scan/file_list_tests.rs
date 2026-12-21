use super::*;
use crate::scan::ObjectLocation;
use crate::scan::spec::{CommonScanSpec, FileEntry, FileListLeg, StorageBackend, StorageProps};
use arrow::util::display::array_value_to_string;
use lakehouse_catalog::AdlsCred;
use std::collections::BTreeMap;

const SECRET: &str = "VENDED-SECRET-KEY";
const TABLE_ROOT: &str = "s3://bucket/docs/scans";

fn leg() -> FileListLeg {
    FileListLeg {
        table: "docs.scans".into(),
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

fn s3_signer() -> FileUrlSigner {
    let root = ObjectLocation::from_raw(TABLE_ROOT).unwrap();
    FileUrlSigner::new(&s3_storage(), &root, &leg()).expect("an S3 signer builds")
}

#[tokio::test]
async fn an_s3_url_is_a_presigned_get_of_the_one_object_encoded_once_for_an_hour() {
    let file = ObjectLocation::from_raw("s3://bucket/docs/scans/sub/my scan#1 é.pdf").unwrap();

    let url = s3_signer().url(&file).await.expect("the URL signs");

    let parsed = url::Url::parse(&url).unwrap();
    assert_eq!(parsed.host_str(), Some("minio"));
    assert_eq!(
        parsed.path(),
        "/bucket/docs/scans/sub/my%20scan%231%20%C3%A9.pdf"
    );
    let query: std::collections::HashMap<_, _> = parsed.query_pairs().into_owned().collect();
    assert_eq!(query["X-Amz-Expires"], "3600");
    assert_eq!(query["X-Amz-Security-Token"], "VENDED-SESSION-TOKEN");
    assert!(query["X-Amz-Credential"].starts_with("VENDED-AK/"));
    assert!(query.contains_key("X-Amz-Signature"));
    assert!(!url.contains(SECRET), "{url}");
}

#[tokio::test]
async fn an_adls_url_is_the_blob_url_of_the_object_with_the_vended_sas() {
    let storage = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: AdlsCred::Sas("sv=2023-11-03&sr=d&sp=rl&sig=abc%3D".into()),
    };
    let root = ObjectLocation::from_raw("abfss://fs@acct.dfs.core.windows.net/docs").unwrap();
    let signer = FileUrlSigner::new(&storage, &root, &leg()).expect("ADLS builds");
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

#[test]
fn an_adls_signer_needs_a_sas() {
    let storage = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: AdlsCred::AccountKey("ACCOUNT-KEY".into()),
    };
    let root = ObjectLocation::from_raw("abfss://fs@acct.dfs.core.windows.net/docs").unwrap();
    let Err(error) = FileUrlSigner::new(&storage, &root, &leg()) else {
        panic!("an account key signs no FILE_URL");
    };
    let error = error.to_string();
    assert!(
        error.contains("docs.scans") && !error.contains("ACCOUNT-KEY"),
        "{error}"
    );
}

#[tokio::test]
async fn each_assigned_file_is_one_row_with_its_raw_path_and_a_url() {
    let entry = |path: &str, size, modified: &str, media: &str| FileEntry {
        path: path.into(),
        size,
        deletes: Vec::new(),
        partition_values: BTreeMap::from([
            (LAST_MODIFIED.to_string(), Some(modified.to_string())),
            (CONTENT_TYPE.to_string(), Some(media.to_string())),
        ]),
    };
    let spec = ScanSpec {
        common: CommonScanSpec {
            table_root: TABLE_ROOT.into(),
            logical_schema: file_table_fields()
                .into_iter()
                .map(|(field, _)| field)
                .collect(),
            partition_columns: vec![LAST_MODIFIED.into(), CONTENT_TYPE.into()],
            file_list: Some(leg()),
            ..CommonScanSpec::default()
        },
        files: vec![
            entry(
                "a.pdf",
                2_500_000,
                "2026-12-01T10:00:00.123456",
                "application/pdf",
            ),
            entry(
                "sub/my%20scan%231%20%C3%A9.pdf",
                4,
                "2026-12-03T00:00:00.000000",
                "application/pdf",
            ),
        ],
    };
    let root = ObjectLocation::parse_wire(TABLE_ROOT).unwrap();

    let batch = file_rows(&spec, &leg(), &root, &s3_signer())
        .await
        .expect("the rows build without reading an object");

    let column = |name: &str| {
        let array = batch.column_by_name(name).expect(name);
        (0..batch.num_rows())
            .map(|row| array_value_to_string(array, row).unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(column(FILE_PATH), ["a.pdf", "sub/my scan#1 é.pdf"]);
    assert_eq!(column(FILE_SIZE), ["2500000", "4"]);
    assert_eq!(
        column(LAST_MODIFIED),
        ["2026-12-01T10:00:00.123456", "2026-12-03T00:00:00"]
    );
    assert_eq!(column(CONTENT_TYPE), ["application/pdf", "application/pdf"]);
    let urls = column(FILE_URL);
    assert!(
        urls[0].starts_with("http://minio:9000/bucket/docs/scans/a.pdf?"),
        "{urls:?}"
    );
    assert!(
        urls[1].contains("/bucket/docs/scans/sub/my%20scan%231%20%C3%A9.pdf?"),
        "the key is encoded exactly once: {urls:?}"
    );
    assert!(urls.iter().all(|url| !url.contains(SECRET)), "{urls:?}");
}
