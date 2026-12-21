use super::*;
use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::parquet_directory::listed_file;
use crate::adapter::pushdown::test_support::{
    and, ast, compare, like, not, num_lit, or, predicate_equal, read_with_notes, sample_storage,
    str_lit, table_col, timestamp_lit,
};
use crate::adapter::tests::parquet_fixture::object_meta;
use crate::scan::file_list::{FILE_URL, file_table_fields};
use serde_json::Value as Json;

const TABLE_ROOT: &str = "s3://bucket/docs/scans";
const TABLE: &str = "SCANS";
const ODD_NAME: &str = "my scan#1 é.pdf";
const ODD_NAME_WIRE: &str = "my%20scan%231%20%C3%A9.pdf";

fn col(name: &str) -> Json {
    table_col(TABLE, name)
}

fn leg() -> FileListLeg {
    FileListLeg {
        table: "docs.scans".into(),
    }
}

fn root() -> ObjectLocation {
    ObjectLocation::from_raw(TABLE_ROOT).unwrap()
}

/// The listed object at `key` below the bucket, as the listing hands it over.
fn listed(key: &str, size: u64, modified: &str) -> ListedFile {
    let meta = object_meta(key, size, modified.parse().unwrap());
    listed_file(meta, root().key(), FilePattern::AnyFileAtAnyDepth).expect("a file")
}

/// A file table over the objects of the scenario that survive the listing.
fn table(storage: StorageBackend) -> FileTable {
    let odd = format!("docs/scans/{ODD_NAME}");
    let files = [
        ("docs/scans/a.pdf", 25, "2026-12-01T10:00:00.123456Z"),
        ("docs/scans/scans/b.PNG", 10, "2026-12-02T00:00:00Z"),
        ("docs/scans/notes/c", 3, "2026-12-03T00:00:00Z"),
        (odd.as_str(), 4, "2026-12-04T00:00:00Z"),
    ]
    .into_iter()
    .map(|(key, size, modified)| FileAttributes::of(listed(key, size, modified), &root()).unwrap())
    .collect();
    FileTable {
        files,
        table_root: root(),
        storage,
        leg: leg(),
    }
}

fn declared() -> DeclaredSchema {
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
    read_with_notes(
        TABLE,
        notes
            .iter()
            .map(|(name, note)| (name.as_str(), Some(note.as_str()))),
    )
    .expect("the fixed notes read")
    .declared_schema()
}

#[test]
fn a_listed_file_carries_its_raw_path_size_instant_and_media_type() {
    let file = FileAttributes::of(
        listed(
            &format!("docs/scans/sub/{ODD_NAME}"),
            4,
            "2026-12-01T10:00:00.123456Z",
        ),
        &root(),
    )
    .expect("a file below the root");

    assert_eq!(file.entry.path, format!("sub/{ODD_NAME_WIRE}"));
    assert_eq!(file.entry.size, 4);
    let attributes = |values: &BTreeMap<String, Option<String>>| {
        values
            .iter()
            .map(|(name, value)| (name.clone(), value.clone().unwrap()))
            .collect::<Vec<_>>()
    };
    let instant = "2026-12-01T10:00:00.123456";
    let pair = |name: &str, value: &str| (name.to_string(), value.to_string());
    assert_eq!(
        attributes(&file.entry.partition_values),
        vec![
            pair(CONTENT_TYPE, "application/pdf"),
            pair(LAST_MODIFIED, instant),
        ]
    );
    assert_eq!(
        attributes(&file.values),
        vec![
            pair(CONTENT_TYPE, "application/pdf"),
            pair(FILE_PATH, &format!("sub/{ODD_NAME}")),
            pair(FILE_SIZE, "4"),
            pair(LAST_MODIFIED, instant),
        ],
        "a filter compares the raw path, never its wire escape"
    );

    let other_root = ObjectLocation::from_raw("s3://bucket/docs/other").unwrap();
    let outside = listed("docs/scans/x.pdf", 1, "2026-12-01T00:00:00Z");
    assert!(FileAttributes::of(outside, &other_root).is_none());
}

#[tokio::test]
async fn a_filter_on_the_file_attributes_keeps_only_the_files_it_admits() {
    let cases: Vec<(&str, Json, Vec<&str>)> = vec![
        (
            "LIKE on the raw path",
            like(col(FILE_PATH), "%.pdf"),
            vec!["a.pdf", ODD_NAME_WIRE],
        ),
        (
            "= on the raw path of an escaped key",
            predicate_equal(col(FILE_PATH), str_lit(ODD_NAME)),
            vec![ODD_NAME_WIRE],
        ),
        (
            "< on the size as a decimal",
            compare("predicate_less", col(FILE_SIZE), num_lit("4")),
            vec!["notes/c"],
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
                timestamp_lit("2026-12-03 00:00:00.000000"),
                col(LAST_MODIFIED),
            ),
            vec!["notes/c", ODD_NAME_WIRE],
        ),
        (
            "NOT and OR",
            or([
                not(like(col(FILE_PATH), "%.pdf")),
                predicate_equal(col(FILE_SIZE), num_lit("25")),
            ]),
            vec!["a.pdf", "scans/b.PNG", "notes/c"],
        ),
        (
            "AND with a FILE_URL conjunct, which drops no file",
            and([
                like(col(FILE_PATH), "%.pdf"),
                predicate_equal(col(FILE_URL), str_lit("x")),
            ]),
            vec!["a.pdf", ODD_NAME_WIRE],
        ),
    ];
    let table = table(sample_storage());
    let declared = declared();
    for (case, filter, expected) in cases {
        let planned = table
            .prune(&declared, Some(&ast(&filter)))
            .await
            .expect("a file table prunes");
        let paths: Vec<&str> = planned
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect();
        assert_eq!(paths, expected, "{case}");
        assert_eq!(planned.file_list, Some(leg()), "{case}");
        assert_eq!(planned.table_root, TABLE_ROOT, "{case}");
    }
}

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

#[test]
fn only_an_adls_file_table_refuses_a_row_filter() {
    let adls = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: lakehouse_catalog::AdlsCred::Sas("sv=2025-01-05&sr=d&sp=rl&sig=x".into()),
    };

    assert_eq!(
        table(sample_storage()).row_filter_refusal(),
        None,
        "an S3 FILE_URL signs one object, so a row filter limits what it reads"
    );
    assert!(
        table(adls)
            .row_filter_refusal()
            .is_some_and(|reason| reason.contains("whole base location")),
        "an ADLS FILE_URL carries the directory-scoped SAS, which a row filter cannot narrow"
    );
}
