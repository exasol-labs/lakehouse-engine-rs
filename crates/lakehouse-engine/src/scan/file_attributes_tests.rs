use super::*;
use crate::scan::spec::{CommonScanSpec, FileEntry, RowSource};
use crate::scan::test_support::WithFiles;
use arrow::util::display::array_value_to_string;

const TABLE_ROOT: &str = "s3://bucket/docs/scans";

#[test]
fn each_assigned_file_is_one_row_with_its_raw_path_and_its_entry_path_to_sign() {
    let entry = |path: &str, size, modified: &str| {
        let values = [(LAST_MODIFIED, modified), (CONTENT_TYPE, "application/pdf")];
        let values = values.map(|(name, value)| (name.to_string(), Some(value.to_string())));
        FileEntry::with_partition_values(path, size, values.into())
    };
    let spec = CommonScanSpec {
        table_root: TABLE_ROOT.into(),
        logical_schema: file_table_fields().map(|(field, _)| field).into(),
        partition_columns: vec![LAST_MODIFIED.into(), CONTENT_TYPE.into()],
        row_source: RowSource::FileAttributes,
        ..CommonScanSpec::default()
    }
    .with_files(vec![
        entry("a.pdf", 2_500_000, "2026-12-01T10:00:00.123456"),
        entry(
            "sub/my%20scan%231%20%C3%A9.pdf",
            4,
            "2026-12-03T00:00:00.000000",
        ),
    ]);
    let root = ObjectLocation::parse_wire(TABLE_ROOT).unwrap();

    let batch = file_rows(&spec, &root).expect("the rows build without reading an object");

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
    assert_eq!(
        column(FILE_URL),
        ["a.pdf", "sub/my%20scan%231%20%C3%A9.pdf"],
        "the query signs the entry path"
    );
}
