//! Delta deletion vectors applied at scan time, over the vendored `table-with-dv-small`
//! fixture: 10 rows of `value` int32, with a deletion vector removing positions 0 and 9
//! (verified against the real sidecar bytes via `delta_kernel`'s decoder).

use crate::scan_fixture;
use crate::scan_fixture::WithFiles;
use crate::scan_fixture::hooked_store::{count_gets_matching, probed_store, tracking_store};
use crate::scan_fixture::local_files::{
    delete_ref, dir_url, file_size, file_url, local_file_with_deletes, write_delete_parquet,
    write_parquet,
};
use crate::scan_fixture::{
    block_on, inline_storage, run_local_scan, run_scan_with_store, small_batches, total_rows,
};

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use arrow::array::{Int32Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use exasol_udf_sdk::test_support::TestContext;
use exasol_udf_sdk::value::ExaType;
use lakehouse_engine::scan::diagnostics::PhaseTimers;
use lakehouse_engine::scan::spec::{
    CommonScanSpec, DeleteMechanism, DeltaDeletionVectorStorage, FileEntry, ScanSpec,
};
use lakehouse_engine::scan::{register_files, run_raw_scan_with_session, session_config_for_spec};
use object_store::local::LocalFileSystem;
use url::Url;

const FIXTURE_LOGGED_PATH: &str = "vBn[lx{q8@P<9BNH/isA";
const FIXTURE_SIDECAR_NAME: &str = "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin";
const FIXTURE_DATA_FILE_NAME: &str =
    "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet";
const FIXTURE_OFFSET: i32 = 1;
const FIXTURE_SIZE_IN_BYTES: i32 = 36;
const FIXTURE_CARDINALITY: i64 = 2;

/// The same vector's `magicNumber ++ bitmapData`, Z85-encoded as an inline descriptor carries it.
const INLINE_PAYLOAD: &str = "^Bg9^0rr910000000000iXQKl0rr91000315c8Xg000r9";

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/unity/fixtures/table-with-dv-small")
}

fn copy_fixture_data_file(dir: &Path, name: &str) -> (PathBuf, u64) {
    let dest = dir.join(name);
    std::fs::copy(fixture_dir().join(FIXTURE_DATA_FILE_NAME), &dest)
        .unwrap_or_else(|e| panic!("copy fixture data file: {e}"));
    let size = file_size(&file_url(&dest));
    (dest, size)
}

fn copy_fixture_sidecar(dir: &Path, name: &str) -> PathBuf {
    let dest = dir.join(name);
    std::fs::copy(fixture_dir().join(FIXTURE_SIDECAR_NAME), &dest)
        .unwrap_or_else(|e| panic!("copy fixture sidecar: {e}"));
    dest
}

fn fixture_deletion_vector() -> DeleteMechanism {
    DeleteMechanism::DeltaDeletionVector {
        storage: DeltaDeletionVectorStorage::UuidRelative,
        path_or_inline_dv: FIXTURE_LOGGED_PATH.to_string(),
        offset: Some(FIXTURE_OFFSET),
        size_in_bytes: FIXTURE_SIZE_IN_BYTES,
        cardinality: FIXTURE_CARDINALITY,
    }
}

fn absolute_deletion_vector(sidecar_url: &str) -> DeleteMechanism {
    DeleteMechanism::DeltaDeletionVector {
        storage: DeltaDeletionVectorStorage::AbsolutePath,
        path_or_inline_dv: sidecar_url.to_string(),
        offset: Some(FIXTURE_OFFSET),
        size_in_bytes: FIXTURE_SIZE_IN_BYTES,
        cardinality: FIXTURE_CARDINALITY,
    }
}

fn inline_deletion_vector() -> DeleteMechanism {
    DeleteMechanism::DeltaDeletionVector {
        storage: DeltaDeletionVectorStorage::Inline,
        path_or_inline_dv: INLINE_PAYLOAD.to_string(),
        offset: None,
        size_in_bytes: FIXTURE_SIZE_IN_BYTES,
        cardinality: FIXTURE_CARDINALITY,
    }
}

fn scan_spec(
    files: Vec<FileEntry>,
    table_root: &str,
    filter: Option<String>,
    limit: Option<u64>,
) -> ScanSpec {
    CommonScanSpec {
        table_root: table_root.to_string(),
        projection: vec!["VALUE".into()],
        filter,
        limit,
        storage: inline_storage(),
        tuning: small_batches(),
        ..Default::default()
    }
    .with_files(files)
}

const VALUE_EMITS: [ExaType; 1] = [ExaType::Int32];

fn values_of(batches: &[RecordBatch]) -> Vec<i32> {
    let mut out = Vec::new();
    for b in batches {
        let values = b
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("value col");
        for i in 0..b.num_rows() {
            out.push(values.value(i));
        }
    }
    out.sort_unstable();
    out
}

/// Scenario: A UUID-relative deletion vector removes exactly its flagged rows
#[test]
fn uuid_relative_deletion_vector_removes_its_flagged_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (data_path, data_size) = copy_fixture_data_file(dir, FIXTURE_DATA_FILE_NAME);
    copy_fixture_sidecar(dir, FIXTURE_SIDECAR_NAME);

    let entry = FileEntry::with_deletes(
        FIXTURE_DATA_FILE_NAME,
        data_size,
        vec![fixture_deletion_vector()],
    );
    let spec = scan_spec(vec![entry], &dir_url(dir), None, None);
    let rows = run_local_scan(&spec, &file_url(&data_path), &VALUE_EMITS);

    assert_eq!(total_rows(&rows), 8, "10 physical rows minus 2 deleted");
    let values = values_of(&rows);
    assert_eq!(values, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    assert!(!values.contains(&0), "deleted value 0 must be absent");
    assert!(!values.contains(&9), "deleted value 9 must be absent");
}

#[test]
fn inline_deletion_vector_decodes_without_object_store_access() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (data_path, data_size) = copy_fixture_data_file(dir, FIXTURE_DATA_FILE_NAME);

    let entry = FileEntry::with_deletes(
        FIXTURE_DATA_FILE_NAME,
        data_size,
        vec![inline_deletion_vector()],
    );
    let spec = scan_spec(vec![entry], &dir_url(dir), None, None);

    let (store, gets) = tracking_store();
    let rows = block_on(run_scan_with_store(
        &spec,
        &file_url(&data_path),
        store,
        &VALUE_EMITS,
    ))
    .expect("an inline vector must decode without ever reading a sidecar body");

    assert_eq!(total_rows(&rows), 8, "10 physical rows minus 2 deleted");
    assert_eq!(values_of(&rows), vec![1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(
        count_gets_matching(&gets, ".bin"),
        0,
        "no sidecar read was even attempted for an inline vector"
    );
}

#[test]
fn absolute_path_deletion_vector_is_read_verbatim() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (data_path, data_size) = copy_fixture_data_file(dir, FIXTURE_DATA_FILE_NAME);
    let sidecar_path = copy_fixture_sidecar(dir, FIXTURE_SIDECAR_NAME);

    let entry = FileEntry::with_deletes(
        file_url(&data_path),
        data_size,
        vec![absolute_deletion_vector(&file_url(&sidecar_path))],
    );
    let decoy_root = "file:///nonexistent/decoy/root/";
    let spec = scan_spec(vec![entry], decoy_root, None, None);
    let rows = run_local_scan(&spec, &file_url(&data_path), &VALUE_EMITS);

    assert_eq!(
        total_rows(&rows),
        8,
        "the absolute sidecar path was read verbatim"
    );
    assert_eq!(values_of(&rows), vec![1, 2, 3, 4, 5, 6, 7, 8]);
}

/// Scenario: A deletion-vector file shared by several data files is fetched once per shard
#[test]
fn shared_deletion_vector_file_is_fetched_once_per_shard() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (data_a, size_a) = copy_fixture_data_file(dir, "a.snappy.parquet");
    let (_data_b, size_b) = copy_fixture_data_file(dir, "b.snappy.parquet");
    let sidecar_path = copy_fixture_sidecar(dir, FIXTURE_SIDECAR_NAME);
    let shared_dv = absolute_deletion_vector(&file_url(&sidecar_path));

    let entries = vec![
        FileEntry::with_deletes("a.snappy.parquet", size_a, vec![shared_dv.clone()]),
        FileEntry::with_deletes("b.snappy.parquet", size_b, vec![shared_dv]),
    ];
    let spec = scan_spec(entries, &dir_url(dir), None, None);

    let (store, gets) = tracking_store();
    let rows = block_on(run_scan_with_store(
        &spec,
        &file_url(&data_a),
        store,
        &VALUE_EMITS,
    ))
    .expect("raw scan must succeed");

    assert_eq!(
        total_rows(&rows),
        16,
        "two 10-row files minus 2 deletes each"
    );

    let sidecar_reads = count_gets_matching(&gets, FIXTURE_SIDECAR_NAME);
    assert_eq!(
        sidecar_reads, 1,
        "a sidecar shared by two data files must be fetched exactly once for the shard"
    );
}

const DV_READ_TIMEOUT: Duration = Duration::from_secs(30);

#[test]
fn deletion_vector_reads_stay_within_the_connection_budget() {
    const BUDGET: usize = 3;
    const UNIQUE_SIDECARS: usize = 6;

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let mut entries = Vec::with_capacity(UNIQUE_SIDECARS);
    let mut needles = Vec::with_capacity(UNIQUE_SIDECARS);
    for i in 0..UNIQUE_SIDECARS {
        let data_name = format!("data_{i}.snappy.parquet");
        let (_data_path, size) = copy_fixture_data_file(dir, &data_name);
        let sidecar_name = format!("sidecar_{i}.bin");
        let sidecar_path = copy_fixture_sidecar(dir, &sidecar_name);
        entries.push(FileEntry::with_deletes(
            data_name,
            size,
            vec![absolute_deletion_vector(&file_url(&sidecar_path))],
        ));
        needles.push(sidecar_name);
    }

    let mut spec = scan_spec(entries, &dir_url(dir), None, None);
    spec.common.tuning.s3_max_connections = BUDGET;
    // A file's vector loads when its stream opens it, so more streams than permits are needed.
    spec.common.tuning.df_target_partitions = UNIQUE_SIDECARS;

    let (store, peak) = probed_store(needles, BUDGET);

    let register_url = dir_url(dir);
    let rows = block_on(async {
        tokio::time::timeout(
            DV_READ_TIMEOUT,
            run_scan_with_store(&spec, &register_url, store, &VALUE_EMITS),
        )
        .await
        .expect("bounded deletion-vector-read fan-out must finish within the timeout, not hang")
        .expect("raw scan must succeed")
    });

    assert_eq!(
        peak.load(Ordering::SeqCst),
        BUDGET,
        "concurrent deletion-vector reads must peak at EXACTLY the connection budget \
         ({BUDGET}): a lower peak means the fan-out was not exercised, a higher peak means \
         the bound leaked"
    );
    assert_eq!(
        total_rows(&rows),
        UNIQUE_SIDECARS * 8,
        "every shard file loses exactly 2 of its 10 rows"
    );
}

/// Scenario: Deletion vectors compose with projection, filter, LIMIT, and aggregation
#[test]
fn deletion_vectors_compose_with_projection_filter_limit_and_aggregation() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (data_path, data_size) = copy_fixture_data_file(dir, FIXTURE_DATA_FILE_NAME);
    copy_fixture_sidecar(dir, FIXTURE_SIDECAR_NAME);
    let table_root = dir_url(dir);

    let entry = FileEntry::with_deletes(
        FIXTURE_DATA_FILE_NAME,
        data_size,
        vec![fixture_deletion_vector()],
    );
    let filter_spec = scan_spec(
        vec![entry.clone()],
        &table_root,
        Some("\"VALUE\" > 2".to_string()),
        None,
    );
    let filter_rows = run_local_scan(&filter_spec, &file_url(&data_path), &VALUE_EMITS);
    assert_eq!(
        values_of(&filter_rows),
        vec![3, 4, 5, 6, 7, 8],
        "filter pushdown must see only post-delete rows"
    );

    let limit_spec = scan_spec(vec![entry], &table_root, None, Some(3));
    let limit_rows = run_local_scan(&limit_spec, &file_url(&data_path), &VALUE_EMITS);
    assert_eq!(
        values_of(&limit_rows),
        vec![1, 2, 3],
        "LIMIT pushdown must count only post-delete rows (values 0 and 9 are deleted)"
    );

    let agg_entry = FileEntry::with_deletes(
        FIXTURE_DATA_FILE_NAME,
        data_size,
        vec![fixture_deletion_vector()],
    );
    let agg_spec = scan_spec(vec![agg_entry], &table_root, None, None);
    let count = block_on(async {
        let session = SessionContext::new_with_config(session_config_for_spec(&agg_spec));
        session.runtime_env().register_object_store(
            &Url::parse(&file_url(&data_path)).expect("register url"),
            Arc::new(LocalFileSystem::new()),
        );
        register_files(
            &session,
            "scan_target",
            &agg_spec,
            &scan_fixture::resolved_storage(&agg_spec),
        )
        .await
        .expect("register_files must succeed");
        let df = session
            .sql("SELECT COUNT(*) AS c FROM scan_target")
            .await
            .expect("aggregate SQL must plan");
        let batches = df.collect().await.expect("aggregate must execute");
        let column = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column");
        column.value(0)
    });
    assert_eq!(
        count, 8,
        "COUNT(*) over the deletion-vector-carrying table must see only live rows"
    );
}

/// Scenario: A Delta data file carrying no deletion vector scans unchanged
#[test]
fn delta_file_without_a_deletion_vector_scans_unchanged() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (data_path, data_size) = copy_fixture_data_file(dir, FIXTURE_DATA_FILE_NAME);

    let entry = FileEntry::new(FIXTURE_DATA_FILE_NAME, data_size);
    let spec = scan_spec(vec![entry], &dir_url(dir), None, None);
    let rows = run_local_scan(&spec, &file_url(&data_path), &VALUE_EMITS);

    assert_eq!(
        total_rows(&rows),
        10,
        "no rows must be dropped absent a deletion vector"
    );
    assert_eq!(values_of(&rows), (0..10).collect::<Vec<_>>());
}

fn write_iceberg_data_parquet(dir: &Path, relative: &str, values: &[i32]) -> String {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values.to_vec()))])
        .expect("record batch");
    write_parquet(dir, relative, &batch, None)
}

#[test]
fn mixed_iceberg_and_delta_shard_shares_one_position_map_and_limiter() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();

    let iceberg_data_url =
        write_iceberg_data_parquet(dir, "iceberg_data.parquet", &[100, 101, 102, 103, 104]);
    let iceberg_delete_url = write_delete_parquet(
        dir,
        "iceberg_deletes.parquet",
        &[(&iceberg_data_url, 1), (&iceberg_data_url, 3)],
    );

    let (delta_data_path, delta_data_size) = copy_fixture_data_file(dir, FIXTURE_DATA_FILE_NAME);
    copy_fixture_sidecar(dir, FIXTURE_SIDECAR_NAME);

    let entries = vec![
        local_file_with_deletes(&iceberg_data_url, vec![delete_ref(&iceberg_delete_url)]),
        FileEntry::with_deletes(
            FIXTURE_DATA_FILE_NAME,
            delta_data_size,
            vec![fixture_deletion_vector()],
        ),
    ];
    let spec = scan_spec(entries, &dir_url(dir), None, None);
    let rows = run_local_scan(&spec, &file_url(&delta_data_path), &VALUE_EMITS);

    let values = values_of(&rows);
    assert_eq!(
        total_rows(&rows),
        3 + 8,
        "3 Iceberg survivors + 8 Delta survivors"
    );
    for v in [100, 102, 104] {
        assert!(
            values.contains(&v),
            "Iceberg survivor {v} must be present: {values:?}"
        );
    }
    for v in [101, 103] {
        assert!(
            !values.contains(&v),
            "Iceberg-deleted {v} must be absent: {values:?}"
        );
    }
    for v in 1..=8 {
        assert!(
            values.contains(&v),
            "Delta survivor {v} must be present: {values:?}"
        );
    }
    for v in [0, 9] {
        assert!(
            !values.contains(&v),
            "Delta-deleted {v} must be absent: {values:?}"
        );
    }
}

#[test]
fn malformed_deletion_vector_containers_fail_the_scan_without_panicking() {
    let sidecar_bytes = std::fs::read(fixture_dir().join(FIXTURE_SIDECAR_NAME)).unwrap();

    let corruptions: Vec<(&str, Vec<u8>)> = vec![
        ("a container version other than 1", {
            let mut b = sidecar_bytes.clone();
            b[0] = 2;
            b
        }),
        ("a stored size the log contradicts", {
            let mut b = sidecar_bytes.clone();
            b[4] = 0x23;
            b
        }),
        ("a foreign bitmap magic", {
            let mut b = sidecar_bytes.clone();
            b[5] = 0x00;
            b
        }),
        ("a broken CRC-32", {
            let mut b = sidecar_bytes.clone();
            let last = b.len() - 1;
            b[last] = 0x00;
            b
        }),
        (
            "a container truncated before its checksum",
            sidecar_bytes[..20].to_vec(),
        ),
    ];

    for (label, body) in corruptions {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let (data_path, data_size) = copy_fixture_data_file(dir, FIXTURE_DATA_FILE_NAME);
        std::fs::write(dir.join(FIXTURE_SIDECAR_NAME), &body).expect("write corrupted sidecar");

        let entry = FileEntry::with_deletes(
            FIXTURE_DATA_FILE_NAME,
            data_size,
            vec![fixture_deletion_vector()],
        );
        let spec = scan_spec(vec![entry], &dir_url(dir), None, None);

        let session = SessionContext::new_with_config(session_config_for_spec(&spec));
        session.runtime_env().register_object_store(
            &Url::parse(&file_url(&data_path)).expect("register url"),
            Arc::new(LocalFileSystem::new()),
        );
        let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
            TestContext::scalar(vec![]),
            &[ExaType::Int32],
        );
        let mut timers = PhaseTimers::start();
        let err = block_on(run_raw_scan_with_session(
            &mut ctx,
            &session,
            &spec,
            &scan_fixture::resolved_storage(&spec),
            &mut timers,
        ))
        .expect_err(&format!("{label} must be refused, not applied"));
        let msg = err.to_string();
        assert!(
            msg.contains("deletion vector"),
            "{label}: error must name the deletion vector: {msg}"
        );
        assert!(
            msg.contains(FIXTURE_DATA_FILE_NAME),
            "{label}: error must name the affected data file: {msg}"
        );
        assert!(
            ctx.batches().is_empty(),
            "{label}: no batch may be emitted before the scan fails: {:?}",
            ctx.into_batches()
        );
    }
}
