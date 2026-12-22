use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use lakehouse_engine::scan::spec::{DeleteMechanism, FileEntry};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::properties::WriterProperties;
use url::Url;

/// Iceberg reserved field-ids; duplicated because the engine's constants are `pub(crate)`.
const FIELD_ID_POSITIONAL_DELETE_FILE_PATH: i32 = 2_147_483_546;
const FIELD_ID_POSITIONAL_DELETE_POS: i32 = 2_147_483_545;

pub fn file_url(path: &Path) -> String {
    Url::from_file_path(path)
        .expect("absolute path")
        .to_string()
}

pub fn dir_url(path: &Path) -> String {
    Url::from_directory_path(path)
        .expect("absolute path")
        .to_string()
}

pub fn file_size(file_url: &str) -> u64 {
    let path = Url::parse(file_url)
        .expect("valid file URL")
        .to_file_path()
        .expect("file:// URL");
    std::fs::metadata(&path)
        .unwrap_or_else(|e| panic!("stat {}: {e}", path.display()))
        .len()
}

pub fn local_file(file_url: &str) -> FileEntry {
    FileEntry::new(file_url, file_size(file_url))
}

pub fn local_file_with_deletes(file_url: &str, deletes: Vec<DeleteMechanism>) -> FileEntry {
    FileEntry::with_deletes(file_url, file_size(file_url), deletes)
}

pub fn delete_ref(file_url: &str) -> DeleteMechanism {
    DeleteMechanism::IcebergPositionalDelete {
        path: file_url.to_string(),
        size: file_size(file_url),
    }
}

pub fn field_id_meta(id: i32) -> HashMap<String, String> {
    HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])
}

pub fn row_groups_of(rows: usize) -> Option<WriterProperties> {
    Some(
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows))
            .build(),
    )
}

/// Returns the written file's URL.
pub fn write_parquet(
    dir: &Path,
    relative: &str,
    batch: &RecordBatch,
    props: Option<WriterProperties>,
) -> String {
    let path = dir.join(relative);
    std::fs::create_dir_all(path.parent().expect("a file path")).expect("create parent dir");
    let file = std::fs::File::create(&path).expect("create parquet file");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), props).expect("arrow writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close writer");
    file_url(&path)
}

/// `id` holds `ids` and `name` holds `row-{id}`. Neither column carries a field id.
pub fn write_id_name_parquet(
    dir: &Path,
    relative: &str,
    ids: impl IntoIterator<Item = i64>,
    row_group: usize,
) -> String {
    let ids: Vec<i64> = ids.into_iter().collect();
    let names: Vec<String> = ids.iter().map(|id| format!("row-{id}")).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("record batch");
    write_parquet(dir, relative, &batch, row_groups_of(row_group))
}

pub fn write_delete_parquet(dir: &Path, relative: &str, entries: &[(&str, i64)]) -> String {
    write_delete_parquet_with(dir, relative, entries, None)
}

pub fn write_delete_parquet_with(
    dir: &Path,
    relative: &str,
    entries: &[(&str, i64)],
    props: Option<WriterProperties>,
) -> String {
    let schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false)
            .with_metadata(field_id_meta(FIELD_ID_POSITIONAL_DELETE_FILE_PATH)),
        Field::new("pos", DataType::Int64, false)
            .with_metadata(field_id_meta(FIELD_ID_POSITIONAL_DELETE_POS)),
    ]));
    let paths: Vec<&str> = entries.iter().map(|(p, _)| *p).collect();
    let positions: Vec<i64> = entries.iter().map(|(_, pos)| *pos).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(paths)),
            Arc::new(Int64Array::from(positions)),
        ],
    )
    .expect("record batch");
    write_parquet(dir, relative, &batch, props)
}
