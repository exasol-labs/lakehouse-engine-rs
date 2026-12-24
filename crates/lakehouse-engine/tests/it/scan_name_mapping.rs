//! `schema.name-mapping.default` field-id resolution for Parquet columns without field-ids.

use crate::scan_fixture::WithFiles;
use crate::scan_fixture::local_files::{file_size, write_parquet};
use crate::scan_fixture::{
    block_on, inline_storage, logical_field, run_scan_with_store, small_batches,
};

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use exasol_udf_sdk::value::ExaType;
use lakehouse_engine::scan::spec::{
    CommonScanSpec, FileEntry, LogicalField, NameMappingEntry, ScanSpec,
};
use object_store::local::LocalFileSystem;

/// Neither column carries `PARQUET:field_id`. `id` holds `0..rows`, the other `10 * id`.
fn write_local_parquet_two_int_cols(
    dir: &std::path::Path,
    relative: &str,
    id_col_name: &str,
    other_col_name: &str,
    rows: i64,
) -> String {
    let schema = Arc::new(Schema::new(vec![
        Field::new(id_col_name, DataType::Int64, false),
        Field::new(other_col_name, DataType::Int64, true),
    ]));
    let ids: Vec<i64> = (0..rows).collect();
    let others: Vec<i64> = (0..rows).map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(others)),
        ],
    )
    .expect("record batch");
    write_parquet(dir, relative, &batch, None)
}

fn name_mapping_spec(
    file_url: String,
    file_size: u64,
    logical_schema: Vec<LogicalField>,
    name_mapping: Vec<NameMappingEntry>,
) -> ScanSpec {
    CommonScanSpec {
        projection: vec!["ID".into(), "NEW_COL".into()],
        logical_schema,
        name_mapping,
        storage: inline_storage(),
        tuning: small_batches(),
        ..Default::default()
    }
    .with_files(vec![FileEntry::new(file_url, file_size)])
}

/// `new_col` is nullable so an unresolved binding NULL-fills silently, making "never NULL" the proof.
fn logical_schema() -> Vec<LogicalField> {
    vec![
        logical_field(Some(1), "id", "int64", false),
        logical_field(Some(2), "new_col", "int64", true),
    ]
}

fn mapping_entry(name: &str, field_id: i32) -> NameMappingEntry {
    NameMappingEntry {
        names: vec![name.to_string()],
        field_id,
        fields: Vec::new(),
    }
}

fn id_to_new_col(batches: &[RecordBatch]) -> HashMap<i64, Option<i64>> {
    let mut out = HashMap::new();
    for b in batches {
        assert_eq!(
            b.schema().field(1).name(),
            "NEW_COL",
            "the renamed column must be emitted under its CURRENT logical name"
        );
        let ids = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id col");
        let values = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("new_col col");
        for i in 0..b.num_rows() {
            let value = if values.is_null(i) {
                None
            } else {
                Some(values.value(i))
            };
            out.insert(ids.value(i), value);
        }
    }
    out
}

#[test]
fn name_mapping_resolves_no_field_id_column() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let rows = 30;
    let file_url = write_local_parquet_two_int_cols(dir, "renamed.parquet", "id", "old_col", rows);
    let file_size = file_size(&file_url);

    let spec = name_mapping_spec(
        file_url.clone(),
        file_size,
        logical_schema(),
        vec![mapping_entry("id", 1), mapping_entry("old_col", 2)],
    );

    let batches = block_on(run_scan_with_store(
        &spec,
        &file_url,
        Arc::new(LocalFileSystem::new()),
        &[ExaType::Int64, ExaType::Int64],
    ))
    .expect("raw scan must succeed");
    let by_id = id_to_new_col(&batches);
    assert_eq!(by_id.len(), rows as usize, "row count");

    for (id, value) in &by_id {
        assert_eq!(
            *value,
            Some(id * 10),
            "row {id}: NEW_COL must carry the real file value via name-mapping resolution, never NULL"
        );
    }
}

/// Scenario: A column is never bound by name to a field-id-bound logical field
#[test]
fn a_same_named_column_the_mapping_omits_reads_null() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let rows = 30;
    let file_url = write_local_parquet_two_int_cols(dir, "omitted.parquet", "id", "new_col", rows);
    let file_size = file_size(&file_url);

    let spec = name_mapping_spec(
        file_url.clone(),
        file_size,
        logical_schema(),
        vec![mapping_entry("id", 1)],
    );

    let batches = block_on(run_scan_with_store(
        &spec,
        &file_url,
        Arc::new(LocalFileSystem::new()),
        &[ExaType::Int64, ExaType::Int64],
    ))
    .expect("raw scan must succeed");
    let by_id = id_to_new_col(&batches);
    assert_eq!(by_id.len(), rows as usize, "row count");
    assert!(
        by_id.values().all(Option::is_none),
        "NEW_COL must read NULL, never the file's same-named column the mapping omits"
    );
}

/// Scenario: A column is never bound by name to a field-id-bound logical field
#[test]
fn a_file_without_field_ids_or_a_mapping_fails_a_required_column() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let file_url = write_local_parquet_two_int_cols(dir, "unmapped.parquet", "id", "new_col", 3);
    let file_size = file_size(&file_url);

    let spec = name_mapping_spec(file_url.clone(), file_size, logical_schema(), vec![]);

    let error = block_on(run_scan_with_store(
        &spec,
        &file_url,
        Arc::new(LocalFileSystem::new()),
        &[ExaType::Int64, ExaType::Int64],
    ))
    .expect_err("the required `id` must not bind the file's same-named column")
    .to_string();
    assert!(error.contains("'id'"), "{error}");
}
