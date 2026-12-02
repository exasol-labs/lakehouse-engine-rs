use crate::scan_fixture;
use crate::scan_fixture::WithFiles;

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use exasol_udf_sdk::error::UdfError;
use exasol_udf_sdk::test_support::{EmitPolicy, TestContext};
use exasol_udf_sdk::value::{ExaType, Value};
use lakehouse_engine::scan::diagnostics::PhaseTimers;
use lakehouse_engine::scan::spec::{
    AggKind, AggregatePlan, ColumnRef, CommonScanSpec, FileEntry, JoinSpec, JoinType, LogicalField,
    ProjectionItem, ScanSpec, ScanStorage, ScanTuning, SortKey, StorageBackend, StorageProps,
};
use lakehouse_engine::scan::{
    build_join_physical_plan, run_raw_scan_with_session, run_scan_one, session_config_for_spec,
};

use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::properties::WriterProperties;

use crate::scan_plan_shape::sum_row_groups_pruned;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build test runtime")
        .block_on(future)
}

fn total_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

fn file_url(path: &std::path::Path) -> String {
    url::Url::from_file_path(path)
        .expect("absolute path")
        .to_string()
}

fn sized(url: String) -> (String, u64) {
    let len = std::fs::metadata(url.strip_prefix("file://").unwrap_or(&url))
        .map(|m| m.len())
        .unwrap_or(0);
    (url, len)
}

/// The orders fact relation: [`qualified`] binds every column without the `C_` prefix to it.
fn write_orders(dir: &std::path::Path) -> (String, u64) {
    let field_id_meta =
        |id: i32| HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false).with_metadata(field_id_meta(1)),
        Field::new("o_custkey", DataType::Int64, false).with_metadata(field_id_meta(2)),
        Field::new("o_totalprice", DataType::Float64, false).with_metadata(field_id_meta(3)),
    ]));
    let path = dir.join("orders.parquet");
    let file = std::fs::File::create(&path).expect("create orders parquet");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).expect("arrow writer");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 2, 3, 4, 5, 6])),
            Arc::new(Int64Array::from(vec![10i64, 20, 30, 10, 20, 999])),
            Arc::new(Float64Array::from(vec![
                100.0, 200.0, 300.0, 400.0, 500.0, 600.0,
            ])),
        ],
    )
    .expect("orders batch");
    writer.write(&batch).expect("write orders");
    writer.close().expect("close orders");
    sized(file_url(&path))
}

fn write_customer(dir: &std::path::Path) -> (String, u64) {
    let field_id_meta =
        |id: i32| HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false).with_metadata(field_id_meta(1)),
        Field::new("c_name", DataType::Utf8, false).with_metadata(field_id_meta(2)),
    ]));
    let path = dir.join("customer.parquet");
    let file = std::fs::File::create(&path).expect("create customer parquet");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).expect("arrow writer");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10i64, 20, 30])),
            Arc::new(StringArray::from(vec!["Alice", "Bob", "Carol"])),
        ],
    )
    .expect("customer batch");
    writer.write(&batch).expect("write customer");
    writer.close().expect("close customer");
    sized(file_url(&path))
}

/// Custkey 10's empty name is emitted as `""`, which Exasol receives as NULL.
fn write_customer_with_blank_names(dir: &std::path::Path) -> (String, u64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_name", DataType::Utf8, false),
    ]));
    let path = dir.join("customer_blank_names.parquet");
    let file = std::fs::File::create(&path).expect("create customer parquet");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).expect("arrow writer");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10i64, 20, 30])),
            Arc::new(StringArray::from(vec!["", "Bob", "Carol"])),
        ],
    )
    .expect("customer batch");
    writer.write(&batch).expect("write customer");
    writer.close().expect("close customer");
    sized(file_url(&path))
}

/// The first two rows match no dimension row, so a pre-join `LIMIT 2` would emit zero rows.
fn write_orders_leading_unmatched(dir: &std::path::Path) -> (String, u64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_custkey", DataType::Int64, false),
        Field::new("o_totalprice", DataType::Float64, false),
    ]));
    let path = dir.join("orders_leading_unmatched.parquet");
    let file = std::fs::File::create(&path).expect("create orders parquet");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).expect("arrow writer");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 2, 3, 4, 5])),
            Arc::new(Int64Array::from(vec![999i64, 999, 10, 20, 30])),
            Arc::new(Float64Array::from(vec![100.0, 200.0, 300.0, 400.0, 500.0])),
        ],
    )
    .expect("orders batch");
    writer.write(&batch).expect("write orders");
    writer.close().expect("close orders");
    sized(file_url(&path))
}

fn s3_backend(endpoint: &str, secret: &str) -> StorageBackend {
    StorageBackend::S3(StorageProps {
        endpoint: endpoint.into(),
        region: "us-east-1".into(),
        access_key: "test-access-key".into(),
        secret_key: secret.into(),
        allow_http: true,
        ..Default::default()
    })
}

fn storage() -> StorageBackend {
    s3_backend("http://localhost:9000", "TOPSECRETVALUE")
}

/// A secret distinct from `storage()`'s, so the two join sides never share a credential.
fn dim_storage() -> StorageBackend {
    s3_backend("http://localhost:9000", "DIMSECRETVALUE")
}

fn join_spec(
    fact_files: Vec<(String, u64)>,
    dim_files: Vec<(String, u64)>,
    projection: Vec<&str>,
    filter: Option<&str>,
    limit: Option<u64>,
) -> ScanSpec {
    CommonScanSpec {
        projection: projection
            .into_iter()
            .map(|name| ProjectionItem::Column(qualified(name)))
            .collect(),
        filter: filter.map(Into::into),
        join: Some(JoinSpec {
            files: dim_files.into_iter().map(FileEntry::from).collect(),
            condition: JOIN_CONDITION.into(),
            post_join_limit: limit,
            ..scan_fixture::join_spec(ScanStorage::Inline(dim_storage()))
        }),
        storage: ScanStorage::Inline(storage()),
        // Above one target partition DataFusion defaults joins to `Partitioned` mode.
        tuning: ScanTuning {
            df_target_partitions: 4,
            ..Default::default()
        },
        ..Default::default()
    }
    .with_files(fact_files.into_iter().map(FileEntry::from).collect())
}

fn run_join(spec: &ScanSpec, emits: &[ExaType]) -> Vec<RecordBatch> {
    block_on(async {
        let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
            TestContext::scalar(vec![]).with_emit_policy(EmitPolicy::Reject(UdfError::User(
                "join path must use emit_batch".into(),
            ))),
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
        .expect("join scan must succeed");
        ctx.into_batches()
    })
}

fn ordered_join_spec(
    fact: (String, u64),
    dim: (String, u64),
    order_by: Vec<SortKey>,
    limit: u64,
) -> ScanSpec {
    let mut spec = join_spec(
        vec![fact],
        vec![dim],
        vec!["O_ORDERKEY", "C_NAME"],
        None,
        Some(limit),
    );
    spec.common
        .join
        .as_mut()
        .expect("join_spec carries a join block")
        .post_join_order_by = order_by;
    spec
}

fn ordered_top_n_join_fixture() -> (tempfile::TempDir, ScanSpec) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_orders(dir);
    let customer = write_customer(dir);

    let mut spec = ordered_join_spec(
        orders,
        customer,
        vec![
            sort_key("C_NAME", false, false),
            sort_key("O_ORDERKEY", true, true),
        ],
        2,
    );
    spec.common.order_by = vec![SortKey {
        column: "O_ORDERKEY".into(),
        ascending: true,
        nulls_last: true,
    }];
    (tmp, spec)
}

const DIM_ALIAS: &str = "LHS_T0";
const FACT_ALIAS: &str = "LHS_T1";
const JOIN_CONDITION: &str = "\"LHS_T0\".\"C_CUSTKEY\" = \"LHS_T1\".\"O_CUSTKEY\"";

/// The TPC-H prefix names the relation: `C_` is the customer dimension, `O_` the orders fact.
fn qualified(column: &str) -> ColumnRef {
    let relation = if column.starts_with("C_") {
        DIM_ALIAS
    } else {
        FACT_ALIAS
    };
    ColumnRef::qualified(relation, column)
}

fn sort_key(column: &str, ascending: bool, nulls_last: bool) -> SortKey {
    SortKey {
        column: qualified(column),
        ascending,
        nulls_last,
    }
}

fn orderkey_name_rows(batches: &[RecordBatch]) -> Vec<(i64, String)> {
    let mut rows = Vec::new();
    for batch in batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("O_ORDERKEY must be Int64");
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("C_NAME must be Utf8");
        for i in 0..batch.num_rows() {
            rows.push((keys.value(i), names.value(i).to_string()));
        }
    }
    rows
}

/// Scenario: Scan reconstitutes a join scan spec carrying two file lists
#[test]
fn join_spec_reconstitutes_two_file_lists() {
    let fact = vec![
        ("s3://w/orders/f0.parquet".to_string(), 111u64),
        ("s3://w/orders/f1.parquet".to_string(), 222),
    ];
    let dim = vec![("s3://w/customer/c0.parquet".to_string(), 42u64)];
    let spec = join_spec(
        fact.clone(),
        dim.clone(),
        vec!["O_ORDERKEY", "C_NAME"],
        None,
        None,
    );

    let common_json = spec.to_common_json();
    let files_json = ScanSpec::files_json(&spec.files);

    let reconstituted =
        ScanSpec::from_parts_json(&common_json, &files_json).expect("from_parts_json");

    assert_eq!(
        reconstituted.files,
        fact.into_iter().map(FileEntry::from).collect::<Vec<_>>(),
        "fact file list must round-trip"
    );

    let join = reconstituted
        .common
        .join
        .expect("join block must survive the split/merge");
    assert_eq!(
        join.files,
        dim.into_iter().map(FileEntry::from).collect::<Vec<_>>(),
        "dimension file list must round-trip"
    );
    assert_eq!(join.join_type, JoinType::Inner);
    assert_eq!(join.condition, JOIN_CONDITION);

    assert_ne!(
        reconstituted.files, join.files,
        "fact and dimension file lists must be distinct"
    );
}

/// Scenario: Scan registers both tables and executes the inner equi-join
#[test]
fn join_registers_each_side_against_its_own_backend() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_orders(dir);
    let customer = write_customer(dir);

    let spec = join_spec(
        vec![orders],
        vec![customer],
        vec!["O_ORDERKEY", "C_NAME"],
        None,
        None,
    );
    let batches = run_join(&spec, &[ExaType::Int64, scan_fixture::varchar()]);

    assert_eq!(
        total_rows(&batches),
        5,
        "inner join must drop the unmatched order"
    );

    let mut got: HashMap<i64, String> = HashMap::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 2, "projection is exactly two columns");
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("O_ORDERKEY must be Int64");
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("C_NAME must be Utf8");
        for i in 0..batch.num_rows() {
            got.insert(keys.value(i), names.value(i).to_string());
        }
    }

    let expected: HashMap<i64, String> = [
        (1, "Alice"),
        (2, "Bob"),
        (3, "Carol"),
        (4, "Alice"),
        (5, "Bob"),
    ]
    .into_iter()
    .map(|(k, v)| (k, v.to_string()))
    .collect();
    assert_eq!(
        got, expected,
        "each matched order pairs with its customer name"
    );
}

/// Scenario: Join projection, filter, and LIMIT are applied and rows streamed through the Arrow C Data Interface
#[test]
fn join_projection_filter_limit_streamed() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_orders(dir);
    let customer = write_customer(dir);

    let spec = join_spec(
        vec![orders],
        vec![customer],
        vec!["O_ORDERKEY", "O_TOTALPRICE", "C_NAME"],
        Some("\"LHS_T1\".\"O_CUSTKEY\" = 10"),
        Some(1),
    );
    let batches = run_join(
        &spec,
        &[ExaType::Int64, ExaType::Double, scan_fixture::varchar()],
    );

    assert_eq!(
        total_rows(&batches),
        1,
        "filter (custkey=10) yields 2 rows, LIMIT 1 keeps exactly one"
    );
    let batch = &batches[0];
    assert_eq!(
        batch.num_columns(),
        3,
        "projection spans both tables: O_ORDERKEY, O_TOTALPRICE, C_NAME"
    );
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("O_ORDERKEY must be Int64");
    batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("O_TOTALPRICE must be Float64");
    let name = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("C_NAME must be Utf8");
    // Which order survives is nondeterministic, but both belong to Alice.
    assert_eq!(name.value(0), "Alice", "the custkey-10 customer is Alice");
}

/// The rows a join spec carrying `aggregates` emits, sorted by their debug text.
fn run_join_aggregate(
    group_keys: Option<Vec<String>>,
    aggregates: Vec<AggregatePlan>,
    emits: &[ExaType],
) -> Vec<Vec<Value>> {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let mut spec = join_spec(
        vec![write_orders(dir)],
        vec![write_customer(dir)],
        Vec::new(),
        None,
        None,
    );
    spec.common.group_keys = group_keys;
    spec.common.aggregates = Some(aggregates);

    let mut ctx =
        TestContext::scalar(vec![]).with_output_columns(scan_fixture::output_columns(emits));
    let storage = scan_fixture::resolved_storage(&spec);
    block_on(run_scan_one(&mut ctx, spec, &storage, |spec, _, _, _| {
        Ok(SessionContext::new_with_config(session_config_for_spec(
            spec,
        )))
    }))
    .expect("an aggregate over a join must run");
    let mut rows = ctx.emitted().to_vec();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn fact_aggregate(kind: AggKind, fact_column: &str) -> AggregatePlan {
    AggregatePlan {
        kind,
        column: None,
        arg_expr: Some(format!(r#""{FACT_ALIAS}"."{fact_column}""#)),
    }
}

/// Scenario: A join scan spec that carries aggregates emits partial aggregates of the joined rows
#[test]
fn join_with_aggregates_emits_partial_aggregates_of_the_joined_rows() {
    let aggregates = || {
        vec![
            fact_aggregate(AggKind::Sum, "O_TOTALPRICE"),
            fact_aggregate(AggKind::CountCol, "O_ORDERKEY"),
        ]
    };
    let group = |name: &str, sum: f64, count: i64| {
        vec![
            Value::String(name.into()),
            Value::Double(sum),
            Value::Int64(count),
        ]
    };

    // Order 6 matches no customer, so no group counts it.
    let grouped = run_join_aggregate(
        Some(vec![format!(r#""{DIM_ALIAS}"."C_NAME""#)]),
        aggregates(),
        &[scan_fixture::varchar(), ExaType::Double, ExaType::Int64],
    );
    assert_eq!(
        grouped,
        [
            group("Alice", 500.0, 2),
            group("Bob", 700.0, 2),
            group("Carol", 300.0, 1),
        ]
    );

    let single_group = run_join_aggregate(None, aggregates(), &[ExaType::Double, ExaType::Int64]);
    assert_eq!(single_group, [vec![Value::Double(1500.0), Value::Int64(5)]]);
}

/// Scenario: Each side of a broadcast join materializes its own partition columns
#[test]
fn each_join_side_materializes_its_own_partition_columns() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (orders_url, orders_size) = write_orders(dir);
    let (customer_url, customer_size) = write_customer(dir);

    let fact_file = FileEntry::with_partition_values(
        orders_url,
        orders_size,
        BTreeMap::from([("o_region".to_string(), Some("US".to_string()))]),
    );
    let dim_file = FileEntry::with_partition_values(
        customer_url,
        customer_size,
        BTreeMap::from([("c_country".to_string(), Some("CA".to_string()))]),
    );

    let spec = CommonScanSpec {
        projection: ["O_ORDERKEY", "O_REGION", "C_NAME", "C_COUNTRY"]
            .into_iter()
            .map(|name| ProjectionItem::Column(qualified(name)))
            .collect(),
        logical_schema: vec![
            logical_field(1, "o_orderkey", "int64"),
            logical_field(2, "o_custkey", "int64"),
            logical_field(3, "o_totalprice", "float64"),
            logical_field(4, "o_region", "utf8"),
        ],
        partition_columns: vec!["o_region".to_string()],
        join: Some(JoinSpec {
            files: vec![dim_file],
            logical_schema: vec![
                logical_field(1, "c_custkey", "int64"),
                logical_field(2, "c_name", "utf8"),
                logical_field(3, "c_country", "utf8"),
            ],
            condition: JOIN_CONDITION.into(),
            partition_columns: vec!["c_country".to_string()],
            ..scan_fixture::join_spec(ScanStorage::Inline(dim_storage()))
        }),
        storage: ScanStorage::Inline(storage()),
        ..Default::default()
    }
    .with_files(vec![fact_file]);

    let batches = run_join(
        &spec,
        &[
            ExaType::Int64,
            scan_fixture::varchar(),
            scan_fixture::varchar(),
            scan_fixture::varchar(),
        ],
    );

    assert_eq!(
        total_rows(&batches),
        5,
        "inner join must drop the one order (custkey 999) with no matching customer"
    );

    for batch in &batches {
        assert_eq!(batch.num_columns(), 4);
        let region = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("O_REGION must be Utf8");
        let country = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("C_COUNTRY must be Utf8");
        for i in 0..batch.num_rows() {
            assert_eq!(
                region.value(i),
                "US",
                "fact-side partition value must reach the joined row unswapped"
            );
            assert_eq!(
                country.value(i),
                "CA",
                "dimension-side partition value must reach the joined row unswapped"
            );
        }
    }
}

#[test]
fn join_limit_bounds_joined_output_not_scanned_input() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_orders_leading_unmatched(dir);
    let customer = write_customer(dir);

    let spec = join_spec(
        vec![orders],
        vec![customer],
        vec!["O_ORDERKEY", "C_NAME"],
        None,
        Some(2),
    );

    let batches = run_join(&spec, &[ExaType::Int64, scan_fixture::varchar()]);
    assert_eq!(
        total_rows(&batches),
        2,
        "a post-join cap truncates the 3 matching joined rows to 2; a pre-join cap \
         would instead truncate the fact scan to its first 2 (unmatched) rows and \
         emit zero"
    );

    let plan = block_on(async {
        let session = SessionContext::new_with_config(session_config_for_spec(&spec));
        build_join_physical_plan(&session, &spec, &scan_fixture::resolved_storage(&spec))
            .await
            .expect("physical plan must build")
    });
    let hash_join = find_hash_join(&plan).expect("plan must contain a HashJoinExec");
    let hj_any: &dyn Any = hash_join.as_ref();
    let hj = hj_any
        .downcast_ref::<HashJoinExec>()
        .expect("downcast HashJoinExec");

    assert!(
        has_no_fetch_below(hj.left()),
        "the post-join cap must not appear as a fetch on the dimension input"
    );
    assert!(
        has_no_fetch_below(hj.right()),
        "the post-join cap must not appear as a fetch on the fact input"
    );
}

#[test]
fn join_order_by_limit_emits_bounded_top_n_after_join() {
    let (_tmp, spec) = ordered_top_n_join_fixture();

    let batches = run_join(&spec, &[ExaType::Int64, scan_fixture::varchar()]);
    assert_eq!(
        orderkey_name_rows(&batches),
        vec![(3, "Carol".to_string()), (2, "Bob".to_string())],
        "the shard must emit its own top-2 under the join block's ordering"
    );
}

#[test]
fn join_order_by_limit_plans_as_topk_above_join() {
    let (_tmp, spec) = ordered_top_n_join_fixture();

    let plan = block_on(async {
        let session = SessionContext::new_with_config(session_config_for_spec(&spec));
        build_join_physical_plan(&session, &spec, &scan_fixture::resolved_storage(&spec))
            .await
            .expect("physical plan must build")
    });
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        rendered.contains("TopK(fetch="),
        "the post-join ordering and cap must plan as a bounded TopK:\n{rendered}"
    );
    assert!(
        !rendered.contains("SortExec: expr=["),
        "the post-join ordering must not plan as an unbounded full sort:\n{rendered}"
    );

    let hash_join = find_hash_join(&plan).expect("plan must contain a HashJoinExec");
    let hj_any: &dyn Any = hash_join.as_ref();
    let hj = hj_any
        .downcast_ref::<HashJoinExec>()
        .expect("downcast HashJoinExec");
    for (side, input) in [("dimension", hj.left()), ("fact", hj.right())] {
        assert!(
            has_no_fetch_below(input),
            "the post-join cap must not appear as a fetch on the {side} input:\n{rendered}"
        );
        assert!(
            has_no_sort_below(input),
            "the post-join ordering must not appear as a sort on the {side} input:\n{rendered}"
        );
    }
}

/// Scenario: A join shard ranks each sort key by the value it emits
#[test]
fn join_top_n_ranks_an_empty_string_key_as_null() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_orders(dir);
    let customer = write_customer_with_blank_names(dir);
    let emits = [ExaType::Int64, scan_fixture::varchar()];

    let cases = [
        (
            true,
            true,
            vec![(2, "Bob".to_string()), (5, "Bob".to_string())],
            "under ASC NULLS LAST the empty-name rows rank last, as the NULLs Exasol receives",
        ),
        (
            false,
            false,
            vec![(1, String::new()), (4, String::new())],
            "under DESC NULLS FIRST the empty-name rows rank first, as the NULLs Exasol receives",
        ),
    ];
    for (name_ascending, name_nulls_last, expected, message) in cases {
        let spec = ordered_join_spec(
            orders.clone(),
            customer.clone(),
            vec![
                sort_key("C_NAME", name_ascending, name_nulls_last),
                sort_key("O_ORDERKEY", true, true),
            ],
            2,
        );
        assert_eq!(
            orderkey_name_rows(&run_join(&spec, &emits)),
            expected,
            "{message}"
        );
    }
}

/// Scenario: The bounded dimension side is the hash-join build side
#[test]
fn join_build_side_is_dimension() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_orders(dir);
    let customer = write_customer(dir);

    let spec = join_spec(
        vec![orders],
        vec![customer],
        vec!["C_NAME", "O_ORDERKEY", "O_TOTALPRICE"],
        None,
        None,
    );

    let plan = block_on(async {
        let session = SessionContext::new_with_config(session_config_for_spec(&spec));
        build_join_physical_plan(&session, &spec, &scan_fixture::resolved_storage(&spec))
            .await
            .expect("physical plan must build")
    });

    let hash_join = find_hash_join(&plan).expect("plan must contain a HashJoinExec");
    let hj_any: &dyn Any = hash_join.as_ref();
    let hj = hj_any
        .downcast_ref::<HashJoinExec>()
        .expect("downcast HashJoinExec");

    let build_side_cols: Vec<String> = hj
        .left()
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_uppercase())
        .collect();

    // `HashJoinExec` builds from its left child.
    assert!(
        build_side_cols.iter().any(|c| c == "C_NAME"),
        "build side must carry the dimension column C_NAME; got {build_side_cols:?}"
    );
    assert!(
        !build_side_cols
            .iter()
            .any(|c| c == "O_ORDERKEY" || c == "O_TOTALPRICE"),
        "build side must NOT carry fact columns; got {build_side_cols:?}"
    );
    assert_eq!(
        *hj.partition_mode(),
        PartitionMode::CollectLeft,
        "the dimension must be collected whole, not hash-repartitioned"
    );
    let probe = displayable(hj.right().as_ref()).indent(true).to_string();
    assert!(
        probe.contains("predicate=DynamicFilter"),
        "the fact scan must carry the join's dynamic filter:\n{probe}"
    );
}

const CLUSTERED_ROW_GROUPS: i64 = 64;
const CLUSTERED_ROWS_PER_GROUP: i64 = 64;

/// Row group `g` holds only `o_custkey = g`, except the last, whose keys are all NULL.
fn write_clustered_orders(dir: &std::path::Path) -> (String, u64) {
    let rows = CLUSTERED_ROW_GROUPS * CLUSTERED_ROWS_PER_GROUP;
    let null_group = CLUSTERED_ROW_GROUPS - 1;
    let keys: Int64Array = (0..rows)
        .map(|i| Some(i / CLUSTERED_ROWS_PER_GROUP).filter(|g| *g != null_group))
        .collect();
    let batch = RecordBatch::try_from_iter([
        (
            "o_orderkey",
            Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef,
        ),
        ("o_custkey", Arc::new(keys) as ArrayRef),
    ])
    .expect("orders batch");
    write_parquet(
        &dir.join("orders_clustered.parquet"),
        &batch,
        Some(CLUSTERED_ROWS_PER_GROUP as usize),
    )
}

/// Customer `k` is named `c{k}`; a NULL key is named `c_null`.
fn write_keyed_customer(dir: &std::path::Path, name: &str, keys: &[Option<i64>]) -> (String, u64) {
    let names: StringArray = keys
        .iter()
        .map(|k| Some(k.map_or("c_null".to_string(), |k| format!("c{k}"))))
        .collect();
    let batch = RecordBatch::try_from_iter([
        (
            "c_custkey",
            Arc::new(Int64Array::from(keys.to_vec())) as ArrayRef,
        ),
        ("c_name", Arc::new(names) as ArrayRef),
    ])
    .expect("customer batch");
    write_parquet(&dir.join(format!("{name}.parquet")), &batch, None)
}

fn write_parquet(
    path: &std::path::Path,
    batch: &RecordBatch,
    max_row_group_rows: Option<usize>,
) -> (String, u64) {
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(max_row_group_rows)
        .build();
    let file = std::fs::File::create(path).expect("create parquet");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).expect("arrow writer");
    writer.write(batch).expect("write parquet");
    writer.close().expect("close parquet");
    sized(file_url(path))
}

fn clustered_rows(groups: impl IntoIterator<Item = i64>) -> Vec<(i64, String)> {
    groups
        .into_iter()
        .flat_map(|g| {
            (g * CLUSTERED_ROWS_PER_GROUP..(g + 1) * CLUSTERED_ROWS_PER_GROUP)
                .map(move |k| (k, format!("c{g}")))
        })
        .collect()
}

/// Scenario: The fact scan skips row groups that no dimension join key matches
#[test]
fn selective_join_prunes_fact_row_groups_clustered_by_the_join_key() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_clustered_orders(dir);
    // 30 keys exceed DataFusion's default 20-entry IN-list pruning limit, and the odd row groups
    // between them sit inside the keys' min/max bounds, so only the key set can prune them.
    let cases: [(&str, Vec<i64>); 2] = [
        ("contiguous", vec![3, 4, 5]),
        ("scattered", (0..30).map(|k| 2 * k).collect()),
    ];
    for (name, keys) in cases {
        let dim_keys: Vec<Option<i64>> = keys.iter().copied().map(Some).collect();
        let customer = write_keyed_customer(dir, &format!("customer_{name}"), &dim_keys);
        let spec = join_spec(
            vec![orders.clone()],
            vec![customer],
            vec!["O_ORDERKEY", "C_NAME"],
            None,
            None,
        );

        let (rows, pruned, rendered) = block_on(async {
            let session = SessionContext::new_with_config(session_config_for_spec(&spec));
            let plan =
                build_join_physical_plan(&session, &spec, &scan_fixture::resolved_storage(&spec))
                    .await
                    .expect("physical plan must build");
            let batches = collect(Arc::clone(&plan), session.task_ctx())
                .await
                .expect("join must execute");
            (
                total_rows(&batches),
                sum_row_groups_pruned(plan.as_ref()),
                displayable(plan.as_ref()).indent(true).to_string(),
            )
        });

        assert_eq!(
            rows,
            keys.len() * CLUSTERED_ROWS_PER_GROUP as usize,
            "{name}"
        );
        assert_eq!(
            pruned,
            CLUSTERED_ROW_GROUPS as usize - keys.len(),
            "{name}: every fact row group holding no dimension key must be pruned on statistics:\n{rendered}"
        );
    }
}

/// Row group `g` holds only `(o_custkey, o_region) = (g, 10 * g)`, except the last, whose keys are
/// all NULL.
fn write_clustered_orders_with_two_keys(dir: &std::path::Path) -> (String, u64) {
    let rows = CLUSTERED_ROW_GROUPS * CLUSTERED_ROWS_PER_GROUP;
    let null_group = CLUSTERED_ROW_GROUPS - 1;
    let group_key = |scale: i64| -> Int64Array {
        (0..rows)
            .map(|i| Some(i / CLUSTERED_ROWS_PER_GROUP).filter(|g| *g != null_group))
            .map(|g| g.map(|g| g * scale))
            .collect()
    };
    let batch = RecordBatch::try_from_iter([
        (
            "o_orderkey",
            Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef,
        ),
        ("o_custkey", Arc::new(group_key(1)) as ArrayRef),
        ("o_region", Arc::new(group_key(10)) as ArrayRef),
    ])
    .expect("orders batch");
    write_parquet(
        &dir.join("orders_clustered_two_keys.parquet"),
        &batch,
        Some(CLUSTERED_ROWS_PER_GROUP as usize),
    )
}

/// Customer `(k, r)` is named `c{k}`.
fn write_two_key_customer(dir: &std::path::Path, keys: &[(i64, i64)]) -> (String, u64) {
    let batch = RecordBatch::try_from_iter([
        (
            "c_custkey",
            Arc::new(Int64Array::from_iter_values(keys.iter().map(|(k, _)| *k))) as ArrayRef,
        ),
        (
            "c_region",
            Arc::new(Int64Array::from_iter_values(keys.iter().map(|(_, r)| *r))) as ArrayRef,
        ),
        (
            "c_name",
            Arc::new(StringArray::from_iter_values(
                keys.iter().map(|(k, _)| format!("c{k}")),
            )) as ArrayRef,
        ),
    ])
    .expect("customer batch");
    write_parquet(&dir.join("customer_two_keys.parquet"), &batch, None)
}

/// The rows, the pruned fact row groups, the hash join's partition mode, and the rendered physical
/// plan of `spec`'s plan.
fn execute_join_plan(spec: &ScanSpec) -> (Vec<(i64, String)>, usize, PartitionMode, String) {
    block_on(async {
        let session = SessionContext::new_with_config(session_config_for_spec(spec));
        let plan = build_join_physical_plan(&session, spec, &scan_fixture::resolved_storage(spec))
            .await
            .expect("physical plan must build");
        let batches = collect(Arc::clone(&plan), session.task_ctx())
            .await
            .expect("join must execute");
        let hash_join = find_hash_join(&plan).expect("plan must contain a HashJoinExec");
        let hash_join: &dyn Any = hash_join.as_ref();
        let mode = *hash_join
            .downcast_ref::<HashJoinExec>()
            .expect("downcast HashJoinExec")
            .partition_mode();
        // The plan reads text as `Utf8View`; only the emit path casts it to the declared `Utf8`.
        let batches: Vec<RecordBatch> = batches
            .iter()
            .map(|batch| {
                let mut columns = batch.columns().to_vec();
                columns[1] = arrow::compute::cast(&columns[1], &DataType::Utf8).expect("cast");
                RecordBatch::try_from_iter(["o_orderkey", "c_name"].into_iter().zip(columns))
                    .expect("batch")
            })
            .collect();
        let mut rows = orderkey_name_rows(&batches);
        rows.sort();
        (
            rows,
            sum_row_groups_pruned(plan.as_ref()),
            mode,
            displayable(plan.as_ref()).indent(true).to_string(),
        )
    })
}

fn two_key_join_spec(dir: &std::path::Path, dim_keys: &[(i64, i64)], condition: &str) -> ScanSpec {
    let orders = write_clustered_orders_with_two_keys(dir);
    let customer = write_two_key_customer(dir, dim_keys);
    let mut spec = join_spec(
        vec![orders],
        vec![customer],
        vec!["O_ORDERKEY", "C_NAME"],
        None,
        None,
    );
    spec.common
        .join
        .as_mut()
        .expect("a join spec carries a join block")
        .condition = condition.into();
    spec
}

/// Scenario: The fact scan skips row groups that no dimension join key matches
#[test]
fn composite_key_join_prunes_fact_row_groups_outside_each_key_columns_bounds() {
    let tmp = tempfile::tempdir().unwrap();
    // Groups 6 and 7 lie inside the C_CUSTKEY bounds but outside the C_REGION bounds, so only the
    // second key's bounds skip them. Group 4 lies inside both bounds, and no dimension tuple
    // matches it.
    let dim_keys = [(3, 30), (5, 50), (7, 50)];
    let condition = "\"LHS_T0\".\"C_CUSTKEY\" = \"LHS_T1\".\"O_CUSTKEY\" \
                     AND \"LHS_T1\".\"O_REGION\" = \"LHS_T0\".\"C_REGION\"";
    let spec = two_key_join_spec(tmp.path(), &dim_keys, condition);

    let (rows, pruned, mode, rendered) = execute_join_plan(&spec);

    assert_eq!(rows, clustered_rows([3, 5]));
    assert_eq!(
        mode,
        PartitionMode::CollectLeft,
        "a composite key must still build one hash table"
    );
    let outside_some_key_bounds = CLUSTERED_ROW_GROUPS as usize - 3;
    assert!(
        pruned >= outside_some_key_bounds,
        "every fact row group outside the C_CUSTKEY bounds [3, 7] or the C_REGION bounds \
         [30, 50] must be pruned, got {pruned}:\n{rendered}"
    );
}

#[test]
fn expression_key_join_returns_the_inner_join_rows_from_one_hash_table() {
    let tmp = tempfile::tempdir().unwrap();
    let cases = [
        (
            "expression on the dimension side",
            "\"LHS_T0\".\"C_CUSTKEY\" + 1 = \"LHS_T1\".\"O_CUSTKEY\"",
            clustered_rows([4, 6])
                .into_iter()
                .map(|(k, _)| k)
                .collect::<Vec<_>>(),
        ),
        (
            "expression on the fact side",
            "\"LHS_T0\".\"C_CUSTKEY\" = \"LHS_T1\".\"O_CUSTKEY\" - 1",
            clustered_rows([4, 6]).into_iter().map(|(k, _)| k).collect(),
        ),
    ];
    for (case, condition, expected_orderkeys) in cases {
        let spec = two_key_join_spec(tmp.path(), &[(3, 30), (5, 50)], condition);

        let (rows, _, mode, rendered) = execute_join_plan(&spec);

        let orderkeys: Vec<i64> = rows.iter().map(|(k, _)| *k).collect();
        assert_eq!(orderkeys, expected_orderkeys, "{case}:\n{rendered}");
        assert_eq!(mode, PartitionMode::CollectLeft, "{case}:\n{rendered}");
    }
}

#[test]
fn join_returns_exact_rows_whatever_the_dimension_side_keeps() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_clustered_orders(dir);
    let emits = [ExaType::Int64, scan_fixture::varchar()];
    let keyed_groups = 0..CLUSTERED_ROW_GROUPS - 1;
    let all_keys: Vec<Option<i64>> = keyed_groups.clone().map(Some).collect();

    let cases = [
        ("selective", vec![Some(3)], None, clustered_rows([3])),
        (
            "non_selective",
            all_keys.clone(),
            None,
            clustered_rows(keyed_groups),
        ),
        ("no_match", vec![Some(100), Some(200)], None, Vec::new()),
        (
            "empty_after_filter",
            vec![Some(3)],
            Some("\"LHS_T0\".\"C_NAME\" = 'nobody'"),
            Vec::new(),
        ),
        ("null_keys", vec![None, Some(3)], None, clustered_rows([3])),
        (
            "join_key_filter",
            all_keys,
            Some("\"LHS_T1\".\"O_CUSTKEY\" BETWEEN 2 AND 3"),
            clustered_rows([2, 3]),
        ),
    ];
    for (name, keys, filter, expected) in cases {
        let customer = write_keyed_customer(dir, &format!("customer_{name}"), &keys);
        let spec = join_spec(
            vec![orders.clone()],
            vec![customer],
            vec!["O_ORDERKEY", "C_NAME"],
            filter,
            None,
        );
        let mut got = orderkey_name_rows(&run_join(&spec, &emits));
        got.sort();
        assert_eq!(got, expected, "{name}");
    }

    let customer = write_keyed_customer(dir, "customer_top_n", &[Some(3), Some(7)]);
    let spec = ordered_join_spec(
        orders,
        customer,
        vec![sort_key("O_ORDERKEY", false, true)],
        3,
    );
    assert_eq!(
        orderkey_name_rows(&run_join(&spec, &emits)),
        vec![
            (511, "c7".to_string()),
            (510, "c7".to_string()),
            (509, "c7".to_string())
        ],
        "a post-join top-N must rank the joined rows of both kept keys"
    );
}

fn find_hash_join(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let any: &dyn Any = plan.as_ref();
    if any.is::<HashJoinExec>() {
        return Some(Arc::clone(plan));
    }
    for child in plan.children() {
        if let Some(found) = find_hash_join(child) {
            return Some(found);
        }
    }
    None
}

fn has_no_fetch_below(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.fetch().is_none() && plan.children().into_iter().all(has_no_fetch_below)
}

fn has_no_sort_below(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let any: &dyn Any = plan.as_ref();
    !any.is::<SortExec>() && plan.children().into_iter().all(has_no_sort_below)
}

/// Scenario: Scan reports a clear error when an assigned join file is unreadable
#[test]
fn unreadable_join_file_error_redacts_both_sides_credentials() {
    // No S3 store is registered, so neither secret could appear anyway; the falsifiable
    // redaction proof is [`a_dimension_side_read_failure_redacts_the_dimension_sides_credential`].
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orders = write_orders(dir);
    let missing = file_url(&dir.join("does_not_exist_customer.parquet"));

    let spec = join_spec(
        vec![orders],
        vec![(missing, 4096)],
        vec!["O_ORDERKEY", "C_NAME"],
        None,
        None,
    );

    let err = block_on(async {
        let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
            TestContext::scalar(vec![]).with_emit_policy(EmitPolicy::Reject(UdfError::User(
                "join path must use emit_batch".into(),
            ))),
            &[ExaType::Int64, scan_fixture::varchar()],
        );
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
        .expect_err("an unreadable dimension file must error")
    });

    let text = err.to_string();
    assert!(
        text.contains("could not be read"),
        "error must route through the storage-read classifier: {text}"
    );
    assert!(
        !text.contains("TOPSECRETVALUE"),
        "error must not leak the fact side's secret_key value: {text}"
    );
    assert!(
        !text.contains("DIMSECRETVALUE"),
        "error must not leak the dimension side's secret_key value: {text}"
    );
}

/// A loopback endpoint refusing every request with a 403 whose XML body echoes `message`.
///
/// `object_store` folds a non-2xx body into its error, so a body quoting a credential (like
/// S3's `SignatureDoesNotMatch`) makes redaction observable. A 4xx is never retried.
fn refusing_endpoint(message: &str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback endpoint");
    let url = format!(
        "http://{}",
        listener
            .local_addr()
            .expect("bound endpoint has an address")
    );
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <Error><Code>SignatureDoesNotMatch</Code><Message>{message}</Message></Error>"
    );
    let response = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut request_head = [0u8; 4096];
            let _ = std::io::Read::read(&mut stream, &mut request_head);
            let _ = std::io::Write::write_all(&mut stream, response.as_bytes());
        }
    });
    url
}

fn logical_field(field_id: i32, name: &str, arrow_type: &str) -> LogicalField {
    LogicalField {
        field_id: Some(field_id),
        name: name.into(),
        arrow_type: arrow_type.into(),
        nullable: false,
        initial_default: None,
        nested: None,
        physical_name: None,
        constant: None,
    }
}

#[test]
fn a_dimension_side_read_failure_redacts_the_dimension_sides_credential() {
    // The marker proves the refusal body reached the message, so the secret beside it would
    // have leaked without dimension-side redaction. Both sides carry a `logical_schema` because
    // schema inference redacts per-side and would mask the union rule under test.
    const DIM_MARKER: &str = "dimension-side-refusal";
    const FACT_MARKER: &str = "fact-side-refusal";

    let fact_endpoint = refusing_endpoint(&format!("{FACT_MARKER} TOPSECRETVALUE"));
    let dim_endpoint = refusing_endpoint(&format!("{DIM_MARKER} DIMSECRETVALUE"));

    let spec = CommonScanSpec {
        projection: vec![
            ProjectionItem::Column(qualified("O_ORDERKEY")),
            ProjectionItem::Column(qualified("C_NAME")),
        ],
        logical_schema: vec![
            logical_field(1, "o_orderkey", "int64"),
            logical_field(2, "o_custkey", "int64"),
        ],
        join: Some(JoinSpec {
            table_root: "s3://test-bucket/db/dim".into(),
            files: vec![FileEntry::new("data/dim-0.parquet", 4096)],
            logical_schema: vec![
                logical_field(1, "c_custkey", "int64"),
                logical_field(2, "c_name", "utf8"),
            ],
            condition: JOIN_CONDITION.into(),
            ..scan_fixture::join_spec(ScanStorage::Inline(s3_backend(
                &dim_endpoint,
                "DIMSECRETVALUE",
            )))
        }),
        storage: ScanStorage::Inline(s3_backend(&fact_endpoint, "TOPSECRETVALUE")),
        ..Default::default()
    }
    .with_files(vec![FileEntry::new(
        "s3://test-bucket/data/part-0.parquet",
        4096,
    )]);

    let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
        TestContext::scalar(vec![
            Value::String(spec.to_common_json()),
            Value::String(ScanSpec::files_json(&spec.files)),
        ])
        .with_emit_policy(EmitPolicy::Reject(UdfError::User(
            "join path must use emit_batch".into(),
        ))),
        &[ExaType::Int64, scan_fixture::varchar()],
    );
    let err = lakehouse_engine::scan::run_scan(&mut ctx)
        .expect_err("both sides' endpoints refuse every read, so the scan must fail");
    let text = err.to_string();

    assert!(
        text.contains("could not be read"),
        "error must route through the storage-read classifier: {text}"
    );
    assert!(
        text.contains(DIM_MARKER),
        "the DIMENSION endpoint's refusal body must be the one that reached the error \
         (otherwise the secret assertions below are vacuous): {text}"
    );
    assert!(
        !text.contains("DIMSECRETVALUE"),
        "error must not leak the dimension side's secret_key value: {text}"
    );
    assert!(
        !text.contains("TOPSECRETVALUE"),
        "error must not leak the fact side's secret_key value: {text}"
    );
}
