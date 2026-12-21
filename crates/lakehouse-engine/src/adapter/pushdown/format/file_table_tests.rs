use super::*;
use crate::adapter::parquet_directory::tests::{TABLE_ROOT, listed};
use crate::adapter::pushdown::test_support::{Tree, sales_equal, sample_storage};
use crate::scan::file_attributes::file_table_fields;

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

fn root() -> ObjectLocation {
    ObjectLocation::from_raw(&format!("s3://bucket/{TABLE_ROOT}")).unwrap()
}

fn attributes(key: &str) -> FileAttributes {
    FileAttributes::of(listed(key), &root()).expect("the fixture lists below the table root")
}

#[test]
fn a_listed_file_records_the_attributes_a_filter_compares() {
    let file = attributes("sub/b.PNG");

    let expected_values = [
        (CONTENT_TYPE, "image/png"),
        (FILE_PATH, "sub/b.PNG"),
        (FILE_SIZE, "0"),
        (LAST_MODIFIED, "1970-01-01T00:00:00.000000"),
    ]
    .map(|(name, value)| (name.to_string(), Some(value.to_string())));
    assert_eq!(file.values, BTreeMap::from(expected_values));
    assert_eq!(file.entry.path, "sub/b.PNG");
    assert_eq!(
        file.entry.partition_values.keys().collect::<Vec<_>>(),
        [CONTENT_TYPE, LAST_MODIFIED],
        "the scan derives the path and the size from the entry itself"
    );
}

#[tokio::test]
async fn a_filter_on_a_file_attribute_keeps_only_the_matching_files() {
    let table = FileTable {
        files: vec![attributes("a.pdf"), attributes("sub/b.PNG")],
        table_root: root(),
        storage: sample_storage(),
    };
    let declared = DeclaredSchema {
        table: "SCANS".into(),
        logical_schema: file_table_fields().map(|(field, _)| field).into(),
        partition_columns: vec![LAST_MODIFIED.into(), CONTENT_TYPE.into()],
        refused_columns: vec![],
    };

    let planned = table
        .prune(
            &declared,
            Some(&sales_equal(CONTENT_TYPE, "image/png").tree()),
        )
        .await
        .expect("a file table prunes without reading");

    let paths: Vec<&str> = planned
        .files
        .iter()
        .map(|file| file.path.as_str())
        .collect();
    assert_eq!(paths, ["sub/b.PNG"]);
    assert_eq!(planned.row_source, RowSource::FileAttributes);
}
