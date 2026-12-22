use crate::scan_fixture;
use crate::scan_fixture::WithFiles;
use crate::scan_fixture::hooked_store::{ReadHook, hooked_store};
use crate::scan_fixture::local_files::{
    delete_ref, field_id_meta, file_size, row_groups_of, write_delete_parquet, write_parquet,
};
use crate::scan_fixture::{
    block_on, id_name_rows, inline_storage, logical_field, run_scan_with_store, small_batches,
};

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use datafusion::datasource::listing::ListingTableUrl;
use exasol_udf_sdk::value::ExaType;
use futures::StreamExt;
use lakehouse_engine::scan::spec::{
    CommonScanSpec, DeleteMechanism, FileEntry, LogicalField, ScanSpec,
};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use object_store::{GetOptions, GetRange, GetResult, GetResultPayload, ObjectMeta, ObjectStore};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

fn raw_spec(files: Vec<(String, u64)>, table_root: String) -> ScanSpec {
    CommonScanSpec {
        table_root,
        projection: vec!["ID".into(), "NAME".into()],
        storage: inline_storage(),
        tuning: small_batches(),
        ..Default::default()
    }
    .with_files(files.into_iter().map(FileEntry::from).collect())
}

/// Request-count assertions must use this, not [`raw_spec`]: an empty `logical_schema`
/// triggers schema inference, which pre-caches the first file's footer and hides
/// Phase B's real round-trips.
fn raw_spec_with_logical_schema(files: Vec<(String, u64)>, table_root: String) -> ScanSpec {
    CommonScanSpec {
        table_root,
        projection: vec!["ID".into(), "NAME".into()],
        storage: inline_storage(),
        tuning: small_batches(),
        logical_schema: vec![
            logical_field(Some(1), "id", "int64", false),
            logical_field(Some(2), "name", "utf8", false),
        ],
        ..Default::default()
    }
    .with_files(files.into_iter().map(FileEntry::from).collect())
}

fn wide_logical_fields(columns: usize) -> Vec<LogicalField> {
    (0..columns)
        .map(|i| LogicalField {
            field_id: Some((i + 1) as i32),
            name: match i {
                0 => "id".to_string(),
                1 => "name".to_string(),
                _ => format!("c{i}"),
            },
            arrow_type: if i == 1 { "utf8" } else { "int64" }.to_string(),
            nullable: false,
            initial_default: None,
            nested: None,
            physical_name: None,
        })
        .collect()
}

/// The wide logical schema makes the cached footer large while the two-column projection
/// keeps execute-time reads cheap.
fn raw_spec_with_wide_logical_schema(
    files: Vec<(String, u64)>,
    table_root: String,
    columns: usize,
) -> ScanSpec {
    CommonScanSpec {
        table_root,
        projection: vec!["ID".into(), "NAME".into()],
        storage: inline_storage(),
        tuning: small_batches(),
        logical_schema: wide_logical_fields(columns),
        ..Default::default()
    }
    .with_files(files.into_iter().map(FileEntry::from).collect())
}

fn write_local_parquet(dir: &std::path::Path, relative: &str, rows: i64) -> String {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(field_id_meta(1)),
        Field::new("name", DataType::Utf8, false).with_metadata(field_id_meta(2)),
    ]));
    let ids: Vec<i64> = (0..rows).collect();
    let names: Vec<String> = (0..rows).map(|i| format!("row-{i}")).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("record batch");
    write_parquet(dir, relative, &batch, row_groups_of(64))
}

/// `columns × row_groups` sets the cached footer's `memory_size()`, which the session
/// `FileMetadataCache` charges against its limit; columns past `id`/`name` are padding.
fn write_wide_local_parquet(
    dir: &std::path::Path,
    relative: &str,
    columns: usize,
    row_groups: usize,
    rows_per_row_group: usize,
) -> String {
    assert!(
        columns >= 2,
        "the fixture's first two columns are id + name"
    );
    let fields: Vec<Field> = (0..columns)
        .map(|i| {
            match i {
                0 => Field::new("id", DataType::Int64, false),
                1 => Field::new("name", DataType::Utf8, false),
                _ => Field::new(format!("c{i}"), DataType::Int64, false),
            }
            .with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                (i + 1).to_string(),
            )]))
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));

    let rows = (row_groups * rows_per_row_group) as i64;
    let ids: Vec<i64> = (0..rows).collect();
    let names: Vec<String> = (0..rows).map(|i| format!("row-{i}")).collect();
    let mut arrays: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(StringArray::from(names)),
    ];
    for i in 2..columns {
        arrays.push(Arc::new(Int64Array::from(
            (0..rows).map(|r| r + i as i64).collect::<Vec<i64>>(),
        )));
    }
    let batch = RecordBatch::try_new(schema, arrays).expect("record batch");
    write_parquet(dir, relative, &batch, row_groups_of(rows_per_row_group))
}

/// Must match the key production `build_spec_size_index` uses.
fn head_key(abs_file_url: &str) -> ObjectStorePath {
    ListingTableUrl::parse(abs_file_url)
        .expect("listing url")
        .prefix()
        .clone()
}

/// `(location, is_head, range)`.
type LoggedRequest = (ObjectStorePath, bool, Option<GetRange>);

type RequestLog = Arc<std::sync::Mutex<Vec<LoggedRequest>>>;

/// Logs every request. Mirrors the production `SpecSizedObjectStore`: a `head` for a location in
/// `sizes` is answered without inner I/O. `object_store` dispatches `head` as `get_opts(head: true)`.
#[derive(Debug)]
struct RequestLogger {
    sizes: HashMap<ObjectStorePath, u64>,
    log: RequestLog,
}

#[async_trait]
impl ReadHook for RequestLogger {
    async fn get_opts(
        &self,
        inner: &LocalFileSystem,
        location: &ObjectStorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.log
            .lock()
            .unwrap()
            .push((location.clone(), options.head, options.range.clone()));
        if options.head
            && let Some(&size) = self.sizes.get(location)
        {
            let meta = ObjectMeta {
                location: location.clone(),
                last_modified: Utc.timestamp_nanos(0),
                size,
                e_tag: None,
                version: None,
            };
            return Ok(GetResult {
                payload: GetResultPayload::Stream(futures::stream::empty().boxed()),
                meta,
                range: 0..0,
                attributes: object_store::Attributes::default(),
                extensions: Default::default(),
            });
        }
        inner.get_opts(location, options).await
    }
}

fn request_logging_store(
    sizes: HashMap<ObjectStorePath, u64>,
) -> (Arc<dyn ObjectStore>, RequestLog) {
    let log = RequestLog::default();
    let store = hooked_store(RequestLogger {
        sizes,
        log: Arc::clone(&log),
    });
    (store, log)
}

fn head_locations(log: &RequestLog) -> Vec<ObjectStorePath> {
    let log = log.lock().unwrap();
    log.iter()
        .filter(|(_, head, _)| *head)
        .map(|(location, _, _)| location.clone())
        .collect()
}

fn scan_rows(
    spec: &ScanSpec,
    register_url: &str,
    store: Arc<dyn ObjectStore>,
) -> Vec<(i64, String)> {
    let emits = [ExaType::Int64, scan_fixture::varchar()];
    let batches = block_on(run_scan_with_store(spec, register_url, store, &emits))
        .expect("raw scan must succeed");
    id_name_rows(&batches)
}

#[test]
fn scan_uses_spec_size_and_issues_no_head() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let file_url = write_local_parquet(dir, "size_data.parquet", 200);
    let real_size = file_size(&file_url);

    let spec = raw_spec(vec![(file_url.clone(), real_size)], String::new());

    let (discover_store, discover_log) = request_logging_store(HashMap::new());
    let discovered_rows = scan_rows(&spec, &file_url, discover_store);
    assert!(
        !head_locations(&discover_log).is_empty(),
        "discovery scan must issue at least one HEAD to the inner store"
    );

    let key = head_key(&file_url);
    let (spec_store, spec_log) = request_logging_store(HashMap::from([(key.clone(), real_size)]));
    let spec_rows = scan_rows(&spec, &file_url, spec_store);
    let spec_heads = head_locations(&spec_log);
    assert!(
        !spec_heads.is_empty(),
        "spec-size scan must answer the per-file HEAD from the spec size"
    );
    assert!(
        spec_heads.iter().all(|location| *location == key),
        "spec-size scan must issue NO HEAD to the wrapped store: {spec_heads:?}"
    );

    assert_eq!(discovered_rows.len(), 200, "row count");
    assert_eq!(
        spec_rows, discovered_rows,
        "spec-size scan must return rows identical to the discovery-based scan"
    );
}

#[test]
fn relative_and_absolute_entries_resolve_to_same_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let abs_url = write_local_parquet(dir, "data/f.parquet", 150);
    let real_size = file_size(&abs_url);
    let table_root = url::Url::from_file_path(dir).expect("dir url").to_string();

    let abs_spec = raw_spec(vec![(abs_url.clone(), real_size)], String::new());
    let rel_spec = raw_spec(
        vec![("data/f.parquet".to_string(), real_size)],
        table_root.clone(),
    );

    assert_eq!(
        head_key(&abs_url),
        head_key(&format!(
            "{}/data/f.parquet",
            table_root.strip_suffix('/').unwrap_or(&table_root)
        )),
        "relative entry must reconstruct to the same absolute file"
    );

    let abs_rows = scan_rows(&abs_spec, &abs_url, Arc::new(LocalFileSystem::new()));
    let rel_rows = scan_rows(&rel_spec, &abs_url, Arc::new(LocalFileSystem::new()));

    assert_eq!(abs_rows.len(), 150, "row count");
    assert_eq!(
        rel_rows, abs_rows,
        "relative-entry + table_root scan must return the same rows as the absolute-entry scan"
    );
}

#[test]
fn scan_issues_no_head_for_delete_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let data_url = write_local_parquet(dir, "data.parquet", 40);
    let data_size = file_size(&data_url);
    let delete_url = write_delete_parquet(dir, "deletes.parquet", &[(&data_url, 3)]);
    let delete_size = file_size(&delete_url);

    let entry = FileEntry::with_deletes(data_url.clone(), data_size, vec![delete_ref(&delete_url)]);
    let spec = raw_spec(vec![], String::new());
    let mut spec = spec;
    spec.files = vec![entry];

    let mut sizes = HashMap::new();
    sizes.insert(head_key(&data_url), data_size);
    sizes.insert(head_key(&delete_url), delete_size);
    let (store, log) = request_logging_store(sizes);

    let rows = scan_rows(&spec, &data_url, store);
    assert_eq!(rows.len(), 39, "1 row deleted out of 40");

    let recorded = log.lock().unwrap();
    let delete_key = head_key(&delete_url);
    let delete_head_calls = recorded
        .iter()
        .filter(|(loc, head, _)| *head && *loc == delete_key)
        .count();
    assert_eq!(
        delete_head_calls, 0,
        "the positional-delete file must never receive an object-store HEAD: {recorded:?}"
    );
}

#[test]
fn scan_reads_footer_via_range_get_once() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let baseline_url = write_local_parquet(dir, "baseline/data.parquet", 200);
    let baseline_size = file_size(&baseline_url);
    let delta_url = write_local_parquet(dir, "delta/data.parquet", 200);
    let delta_size = file_size(&delta_url);
    // One deleted position, so every row group is still opened as in the baseline.
    let delete_url = write_delete_parquet(dir, "delta/deletes.parquet", &[(&delta_url, 5)]);
    let delete_size = file_size(&delete_url);

    let baseline_entry = FileEntry::new(baseline_url.clone(), baseline_size);
    let delta_entry =
        FileEntry::with_deletes(delta_url.clone(), delta_size, vec![delete_ref(&delete_url)]);

    let mut baseline_spec = raw_spec_with_logical_schema(vec![], String::new());
    baseline_spec.files = vec![baseline_entry];
    let mut delta_spec = raw_spec_with_logical_schema(vec![], String::new());
    delta_spec.files = vec![delta_entry];

    let (baseline_store, baseline_log) =
        request_logging_store(HashMap::from([(head_key(&baseline_url), baseline_size)]));
    let baseline_rows = scan_rows(&baseline_spec, &baseline_url, baseline_store);
    assert_eq!(baseline_rows.len(), 200, "baseline has no deletes");

    let (delta_store, delta_log) = request_logging_store(HashMap::from([
        (head_key(&delta_url), delta_size),
        (head_key(&delete_url), delete_size),
    ]));
    let delta_rows = scan_rows(&delta_spec, &delta_url, delta_store);
    assert_eq!(delta_rows.len(), 199, "1 row deleted out of 200");

    let baseline_data_calls: Vec<Option<GetRange>> = baseline_log
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, head, _)| !head)
        .map(|(_, _, range)| range.clone())
        .collect();
    let delta_data_calls: Vec<Option<GetRange>> = delta_log
        .lock()
        .unwrap()
        .iter()
        .filter(|(loc, head, _)| !head && *loc == head_key(&delta_url))
        .map(|(_, _, range)| range.clone())
        .collect();
    assert_eq!(
        delta_data_calls, baseline_data_calls,
        "attaching a positional delete must not add any extra GET against the data file's own \
         footer/content (shared FileMetadataCache => footer parsed once): baseline={baseline_data_calls:?} delta={delta_data_calls:?}"
    );
}

/// Scenario: A data file within the metadata size hint is read in one request
#[test]
fn scan_reads_a_small_delete_carrying_file_in_one_get() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let data_url = write_local_parquet(dir, "data.parquet", 200);
    let data_size = file_size(&data_url);
    let delete_url = write_delete_parquet(dir, "deletes.parquet", &[(&data_url, 5)]);
    let delete_size = file_size(&delete_url);

    let entry = FileEntry::with_deletes(data_url.clone(), data_size, vec![delete_ref(&delete_url)]);
    let mut spec = raw_spec_with_logical_schema(vec![], String::new());
    spec.files = vec![entry];

    let (store, log) = request_logging_store(HashMap::from([
        (head_key(&data_url), data_size),
        (head_key(&delete_url), delete_size),
    ]));
    let rows = scan_rows(&spec, &data_url, store);
    assert_eq!(rows.len(), 199, "one of the 200 rows is deleted");

    let data_key = head_key(&data_url);
    let data_calls: Vec<Option<GetRange>> = log
        .lock()
        .unwrap()
        .iter()
        .filter(|(loc, head, _)| !head && *loc == data_key)
        .map(|(_, _, range)| range.clone())
        .collect();

    assert_eq!(
        data_calls,
        [Some(GetRange::Bounded(0..data_size))],
        "the whole scan must read the data file with one request for the whole file"
    );
}

#[test]
fn scan_reads_each_small_file_once_at_shard_scale() {
    use std::collections::HashSet;

    const COLUMNS: usize = 4;
    const ROW_GROUPS: usize = 64;
    const ROWS_PER_ROW_GROUP: usize = 4;
    const SHARD_FILE_COUNT: usize = 22;

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();

    let mut data_files: Vec<(String, u64)> = Vec::with_capacity(SHARD_FILE_COUNT);
    let mut delete_files: Vec<(String, u64)> = Vec::with_capacity(SHARD_FILE_COUNT);
    for i in 0..SHARD_FILE_COUNT {
        let data_url = write_wide_local_parquet(
            dir,
            &format!("data/f{i}.parquet"),
            COLUMNS,
            ROW_GROUPS,
            ROWS_PER_ROW_GROUP,
        );
        // One position only, so no row group is fully deleted and both runs open every group.
        let delete_url =
            write_delete_parquet(dir, &format!("deletes/d{i}.parquet"), &[(&data_url, 0)]);
        data_files.push((data_url.clone(), file_size(&data_url)));
        delete_files.push((delete_url.clone(), file_size(&delete_url)));
    }

    let sizes: HashMap<ObjectStorePath, u64> = data_files
        .iter()
        .chain(delete_files.iter())
        .map(|(url, size)| (head_key(url), *size))
        .collect();
    let data_keys: HashSet<ObjectStorePath> =
        data_files.iter().map(|(url, _)| head_key(url)).collect();
    let register_url = data_files[0].0.clone();
    let rows_per_file = ROW_GROUPS * ROWS_PER_ROW_GROUP;

    let data_file_gets = |log: &RequestLog| {
        log.lock()
            .unwrap()
            .iter()
            .filter(|(loc, head, _)| !head && data_keys.contains(loc))
            .count()
    };

    let mut free_spec = raw_spec_with_wide_logical_schema(vec![], String::new(), COLUMNS);
    free_spec.files = data_files
        .iter()
        .map(|(url, size)| FileEntry::new(url.clone(), *size))
        .collect();
    let (free_store, free_log) = request_logging_store(sizes.clone());
    let free_rows = scan_rows(&free_spec, &register_url, free_store);
    assert_eq!(
        free_rows.len(),
        SHARD_FILE_COUNT * rows_per_file,
        "the delete-free run must return every fixture row"
    );

    let mut delta_spec = raw_spec_with_wide_logical_schema(vec![], String::new(), COLUMNS);
    delta_spec.files = data_files
        .iter()
        .zip(delete_files.iter())
        .map(|((data_url, data_size), (delete_url, delete_size))| {
            FileEntry::with_deletes(
                data_url.clone(),
                *data_size,
                vec![DeleteMechanism::IcebergPositionalDelete {
                    path: delete_url.clone(),
                    size: *delete_size,
                }],
            )
        })
        .collect();
    let (delta_store, delta_log) = request_logging_store(sizes);
    let delta_rows = scan_rows(&delta_spec, &register_url, delta_store);
    assert_eq!(
        delta_rows.len(),
        SHARD_FILE_COUNT * (rows_per_file - 1),
        "one position deleted per data file"
    );

    assert_eq!(
        data_file_gets(&free_log),
        SHARD_FILE_COUNT,
        "a delete-free shard must read each small data file with one request"
    );
    assert_eq!(
        data_file_gets(&delta_log),
        SHARD_FILE_COUNT,
        "a delete-carrying shard must read each small data file with one request"
    );
}
