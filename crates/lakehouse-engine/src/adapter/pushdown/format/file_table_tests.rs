use super::super::ResolvedScan;
use super::*;
use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::pushdown::test_support::{
    and, compare, like, not, num_lit, or, predicate_equal, read_with_notes, resolve_from_notes,
    sample_storage, str_lit, table_col, timestamp_lit,
};
use crate::adapter::tests::parquet_fixture::in_memory_store;
use crate::scan::file_list::{FILE_URL, file_table_fields};
use serde_json::Value as Json;

const TABLE_ROOT: &str = "s3://bucket/docs/scans";
const TABLE: &str = "SCANS";

fn col(name: &str) -> Json {
    table_col(TABLE, name)
}

fn leg() -> FileListLeg {
    FileListLeg {
        table: "docs.scans".into(),
        url_expires_at_ms: Some(1_767_225_600_000),
    }
}

async fn store() -> Arc<dyn ObjectStore> {
    in_memory_store(&[
        ("docs/scans/a.pdf", &[7; 25]),
        ("docs/scans/scans/b.PNG", &[7; 10]),
        ("docs/scans/notes/c", &[7; 3]),
        ("docs/scans/empty.txt", b""),
        ("docs/scans/my scan#1 é.pdf", &[7; 4]),
        ("docs/scans/_tmp/d.pdf", &[7; 4]),
        ("docs/scans/.keep", &[7; 1]),
        ("docs/other/x.pdf", &[7; 1]),
    ])
    .await
}

async fn resolve(filter: Option<&Json>) -> ResolvedScan {
    let notes: Vec<(String, String)> = file_table_fields()
        .into_iter()
        .map(|(field, partition)| {
            let name = field.name.clone();
            let note = ColumnDeclaration {
                source_type: field,
                partition,
                refused: None,
            };
            (name, note.encode())
        })
        .collect();
    let table = read_with_notes(
        TABLE,
        notes
            .iter()
            .map(|(name, note)| (name.as_str(), Some(note.as_str()))),
    )
    .expect("the fixed notes read");
    let root = ObjectLocation::from_raw(TABLE_ROOT).unwrap();
    let store = store().await;
    resolve_from_notes(
        FileTable::open(&store, &root, &sample_storage(), leg()),
        &table,
        filter,
    )
    .await
    .expect("a file table resolves")
}

fn paths(scan: &ResolvedScan) -> Vec<&str> {
    scan.files.iter().map(|file| file.path.as_str()).collect()
}

/// Scenario: A file table returns one row per file with a URL that reads it
#[tokio::test]
async fn every_file_is_one_entry_with_its_listed_attributes() {
    let scan = resolve(None).await;

    assert_eq!(
        paths(&scan),
        vec![
            "a.pdf",
            "empty.txt",
            "my%20scan%231%20%C3%A9.pdf",
            "notes/c",
            "scans/b.PNG"
        ],
        "every file at any depth, the empty one too, hidden segments never, each wire-escaped"
    );
    assert_eq!(
        scan.files.iter().map(|file| file.size).collect::<Vec<_>>(),
        vec![25, 0, 4, 3, 10]
    );
    let png = &scan.files[4];
    assert_eq!(
        png.partition_values[CONTENT_TYPE].as_deref(),
        Some("image/png")
    );
    let modified = png.partition_values[LAST_MODIFIED].as_deref().unwrap();
    assert!(
        chrono::NaiveDateTime::parse_from_str(modified, "%Y-%m-%dT%H:%M:%S%.6f").is_ok(),
        "{modified}"
    );
    assert_eq!(scan.partition_columns, vec![LAST_MODIFIED, CONTENT_TYPE]);
    assert_eq!(scan.file_list, Some(leg()));
    assert_eq!(scan.table_root, TABLE_ROOT);
}

/// Scenario: A filter on a file attribute drops files before the scan
#[tokio::test]
async fn a_filter_on_the_file_attributes_drops_files_at_plan_time() {
    let cases: Vec<(&str, Json, Vec<&str>)> = vec![
        (
            "LIKE on the raw path",
            like(col(FILE_PATH), "%.pdf"),
            vec!["a.pdf", "my%20scan%231%20%C3%A9.pdf"],
        ),
        (
            "= on the raw path of an escaped key",
            predicate_equal(col(FILE_PATH), str_lit("my scan#1 é.pdf")),
            vec!["my%20scan%231%20%C3%A9.pdf"],
        ),
        (
            "< on the size as a decimal",
            compare("predicate_less", col(FILE_SIZE), num_lit("4")),
            vec!["empty.txt", "notes/c"],
        ),
        (
            "= on the media type",
            predicate_equal(col(CONTENT_TYPE), str_lit("image/png")),
            vec!["scans/b.PNG"],
        ),
        (
            ">= on the last-modified instant",
            compare(
                "predicate_lessequal",
                timestamp_lit("2000-01-01 00:00:00.000000"),
                col(LAST_MODIFIED),
            ),
            vec![
                "a.pdf",
                "empty.txt",
                "my%20scan%231%20%C3%A9.pdf",
                "notes/c",
                "scans/b.PNG",
            ],
        ),
        (
            "NOT and OR",
            or([
                not(like(col(FILE_PATH), "%.pdf")),
                predicate_equal(col(FILE_SIZE), num_lit("25")),
            ]),
            vec!["a.pdf", "empty.txt", "notes/c", "scans/b.PNG"],
        ),
        (
            "AND with a FILE_URL conjunct, which drops no file",
            and([
                like(col(FILE_PATH), "%.pdf"),
                predicate_equal(col(FILE_URL), str_lit("x")),
            ]),
            vec!["a.pdf", "my%20scan%231%20%C3%A9.pdf"],
        ),
    ];
    for (case, filter, expected) in cases {
        let scan = resolve(Some(&filter)).await;
        assert_eq!(paths(&scan), expected, "{case}");
    }
}

/// Scenario: A file table returns one row per file with a URL that reads it
#[test]
fn the_media_type_comes_from_the_extension_without_regard_to_case() {
    for (path, expected) in [
        ("a.pdf", "application/pdf"),
        ("scans/b.PNG", "image/png"),
        ("x.JpEg", "image/jpeg"),
        ("notes/c", "application/octet-stream"),
        ("dir.v2/c", "application/octet-stream"),
        (".profile", "application/octet-stream"),
        ("data.unknownext", "application/octet-stream"),
        (
            "contract.docx",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ),
    ] {
        assert_eq!(content_type(path), expected, "{path}");
    }
}

/// Scenario: An ADLS file table under a row filter is refused
#[tokio::test]
async fn only_an_adls_file_table_refuses_a_row_filter() {
    let root = ObjectLocation::from_raw(TABLE_ROOT).unwrap();
    let store = store().await;
    let s3 = FileTable::open(&store, &root, &sample_storage(), leg())
        .await
        .expect("an S3 file table opens");
    let adls_storage = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: lakehouse_catalog::AdlsCred::Sas("sv=2025-01-05&sr=d&sp=rl&sig=x".into()),
    };
    let adls = FileTable::open(&store, &root, &adls_storage, leg())
        .await
        .expect("an ADLS file table opens");

    assert_eq!(
        s3.row_filter_refusal(),
        None,
        "an S3 FILE_URL signs one object, so a row filter limits what it reads"
    );
    assert!(
        adls.row_filter_refusal()
            .is_some_and(|reason| reason.contains("whole base location")),
        "an ADLS FILE_URL carries the directory-scoped SAS, which a row filter cannot narrow"
    );
}
