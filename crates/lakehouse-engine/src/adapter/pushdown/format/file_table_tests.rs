use super::*;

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

#[tokio::test]
async fn a_filter_on_a_file_attribute_keeps_only_the_matching_listed_files() {
    use crate::adapter::pushdown::test_support::{Tree, sales_equal, sample_storage};
    use crate::adapter::tests::parquet_fixture::in_memory_store;
    use crate::scan::file_attributes::file_table_fields;

    let store: Arc<dyn ObjectStore> = in_memory_store(&[
        ("docs/scans/a.pdf", b"pdf"),
        ("docs/scans/sub/b.PNG", b"png!"),
        ("docs/other.pdf", b"outside"),
    ])
    .await;
    let root = ObjectLocation::from_raw("s3://bucket/docs/scans").unwrap();
    let table = FileTable::open(&store, &root, &sample_storage())
        .await
        .expect("the listing reads no object");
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

    let [file] = planned.files.as_slice() else {
        panic!("one PNG under the root: {:?}", planned.files);
    };
    assert_eq!((file.path.as_str(), file.size), ("sub/b.PNG", 4));
    assert_eq!(
        file.partition_values.get(CONTENT_TYPE),
        Some(&Some("image/png".to_string()))
    );
    assert!(file.partition_values.contains_key(LAST_MODIFIED));
    assert_eq!(planned.row_source, RowSource::FileAttributes);
    assert_eq!(planned.table_root, "s3://bucket/docs/scans");
}
