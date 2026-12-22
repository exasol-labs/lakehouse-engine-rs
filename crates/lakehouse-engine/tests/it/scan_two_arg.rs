use crate::scan_fixture;
use crate::scan_fixture::WithFiles;
use crate::scan_fixture::local_files::{
    delete_ref, local_file, local_file_with_deletes, write_delete_parquet, write_id_name_parquet,
};
use crate::scan_fixture::{block_on, ids_of, inline_storage, small_batches, total_rows};

use arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use exasol_udf_sdk::error::UdfError;
use exasol_udf_sdk::test_support::TestContext;
use exasol_udf_sdk::value::{ExaType, Value};
use lakehouse_engine::scan::diagnostics::PhaseTimers;
use lakehouse_engine::scan::spec::{CommonScanSpec, DeleteMechanism, FileEntry, ScanSpec};
use lakehouse_engine::scan::{read_scan_spec, run_raw_scan_with_session, session_config_for_spec};

fn id_name_as_decimal() -> Vec<ExaType> {
    vec![scan_fixture::decimal(20, 0), scan_fixture::varchar()]
}

fn id_name_as_int64() -> Vec<ExaType> {
    vec![ExaType::Int64, scan_fixture::varchar()]
}

fn scan_spec(file_url: String) -> ScanSpec {
    CommonScanSpec {
        projection: vec!["ID".into(), "NAME".into()],
        filter: Some("\"ID\" >= 10".into()),
        storage: inline_storage(),
        tuning: small_batches(),
        ..Default::default()
    }
    .with_files(vec![local_file(&file_url)])
}

async fn run_with_spec(spec: &ScanSpec, emits: &[ExaType]) -> Vec<RecordBatch> {
    let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
        TestContext::scalar(vec![Value::String(spec.to_json())]),
        emits,
    );
    let session = SessionContext::new_with_config(session_config_for_spec(spec));
    let mut timers = PhaseTimers::start();
    run_raw_scan_with_session(
        &mut ctx,
        &session,
        spec,
        &scan_fixture::resolved_storage(spec),
        &mut timers,
    )
    .await
    .expect("raw scan must succeed");
    ctx.into_batches()
}

async fn run_two_arg(common_json: &str, files_json: &str, emits: &[ExaType]) -> Vec<RecordBatch> {
    let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
        TestContext::scalar(vec![
            Value::String(common_json.to_string()),
            Value::String(files_json.to_string()),
        ]),
        emits,
    );
    let spec = read_scan_spec(&ctx).expect("reconstitute spec from two args");
    let session = SessionContext::new_with_config(session_config_for_spec(&spec));
    let mut timers = PhaseTimers::start();
    run_raw_scan_with_session(
        &mut ctx,
        &session,
        &spec,
        &scan_fixture::resolved_storage(&spec),
        &mut timers,
    )
    .await
    .expect("raw scan must succeed");
    ctx.into_batches()
}

fn spec_for_files(files: Vec<FileEntry>) -> ScanSpec {
    CommonScanSpec {
        projection: vec!["ID".into(), "NAME".into()],
        storage: inline_storage(),
        tuning: small_batches(),
        ..Default::default()
    }
    .with_files(files)
}

#[test]
fn scan_registers_only_assigned_files_two_arg() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let file_url = write_id_name_parquet(dir, "data.parquet", 0..200, 64);
    let spec = scan_spec(file_url);

    let common_json = spec.to_common_json();
    let files_json = ScanSpec::files_json(&spec.files);
    assert!(
        !common_json.contains("\"files\""),
        "common blob must not carry a files key: {common_json}"
    );

    let reconstituted =
        ScanSpec::from_parts_json(&common_json, &files_json).expect("from_parts_json");
    assert_eq!(
        reconstituted, spec,
        "two-arg reconstitution must equal spec"
    );

    let single = block_on(run_with_spec(&spec, &id_name_as_decimal()));
    let two_arg = block_on(run_two_arg(
        &common_json,
        &files_json,
        &id_name_as_decimal(),
    ));

    assert_eq!(total_rows(&single), 190, "single-arg row count");
    assert_eq!(
        total_rows(&two_arg),
        190,
        "two-arg row count must match the filtered file contents"
    );

    assert_eq!(
        two_arg.len(),
        single.len(),
        "two-arg and single-arg must emit the same number of batches"
    );
    assert_eq!(
        two_arg, single,
        "two-arg reconstitution must emit rows identical to the pre-split single-arg path"
    );
}

#[test]
fn two_arg_null_in_either_argument_is_user_error() {
    let files_json = ScanSpec::files_json(&[FileEntry::new("s3://w/f0.parquet", 0)]);
    let common_json = spec_for_files(vec![]).to_common_json();

    let ctx = TestContext::scalar(vec![Value::Null, Value::String(files_json.clone())]);
    let err = read_scan_spec(&ctx).expect_err("NULL common must error");
    assert!(
        matches!(err, UdfError::User(ref m) if m.contains("common") && m.contains("NULL")),
        "NULL common must be a user error naming the common arg: {err:?}"
    );

    let ctx = TestContext::scalar(vec![Value::String(common_json), Value::Null]);
    let err = read_scan_spec(&ctx).expect_err("NULL files must error");
    assert!(
        matches!(err, UdfError::User(ref m) if m.contains("files") && m.contains("NULL")),
        "NULL files must be a user error naming the files arg: {err:?}"
    );
}

#[test]
fn scan_registers_assigned_files_via_parquet_provider() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let assigned_dir = dir.join("assigned");
    let decoy_dir = dir.join("decoy");
    std::fs::create_dir_all(&assigned_dir).unwrap();
    std::fs::create_dir_all(&decoy_dir).unwrap();

    let assigned_url = write_id_name_parquet(&assigned_dir, "data.parquet", 0..30, 8);
    let decoy_url = write_id_name_parquet(&decoy_dir, "data.parquet", 0..500, 64);
    let _ = &decoy_url;

    let entry = local_file(&assigned_url);
    let spec = spec_for_files(vec![entry]);
    let common_json = spec.to_common_json();
    let files_json = ScanSpec::files_json(&spec.files);

    let rows = block_on(run_two_arg(&common_json, &files_json, &id_name_as_int64()));
    let ids = ids_of(&rows);

    assert_eq!(
        total_rows(&rows),
        30,
        "only the assigned file's 30 rows must be scanned, not the decoy's 500"
    );
    assert_eq!(
        ids,
        (0..30).collect::<Vec<_>>(),
        "no decoy id (>= 10_000 range would be impossible here since decoy ids are 0..500, \
         so any leak would inflate the count/ids beyond the assigned file's own range): {ids:?}"
    );
}

#[test]
fn spec_reconstitutes_with_delete_entries() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let data_url = write_id_name_parquet(dir, "data.parquet", 0..20, 8);
    let delete_url =
        write_delete_parquet(dir, "deletes.parquet", &[(&data_url, 2), (&data_url, 9)]);

    let entry = local_file_with_deletes(&data_url, vec![delete_ref(&delete_url)]);
    let spec = spec_for_files(vec![entry]);

    let common_json = spec.to_common_json();
    let files_json = ScanSpec::files_json(&spec.files);
    assert!(
        files_json.contains("deletes.parquet"),
        "per-shard files JSON must carry the delete file: {files_json}"
    );

    let reconstituted =
        ScanSpec::from_parts_json(&common_json, &files_json).expect("from_parts_json");
    assert_eq!(
        reconstituted, spec,
        "two-arg reconstitution must equal the delete-carrying spec"
    );
    assert_eq!(reconstituted.files[0].deletes.len(), 1);
    assert!(matches!(
        reconstituted.files[0].deletes[0],
        DeleteMechanism::IcebergPositionalDelete { .. }
    ));

    let rows = block_on(run_two_arg(&common_json, &files_json, &id_name_as_int64()));
    assert_eq!(total_rows(&rows), 18, "2 of 20 rows deleted");
    let ids = ids_of(&rows);
    assert!(!ids.contains(&2), "position 2 must be deleted: {ids:?}");
    assert!(!ids.contains(&9), "position 9 must be deleted: {ids:?}");
}
