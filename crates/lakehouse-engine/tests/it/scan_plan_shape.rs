use crate::scan_fixture;
use crate::scan_fixture::WithFiles;

use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray, StringViewArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::context::SessionContext;
use datafusion::execution::memory_pool::{
    MemoryLimit, MemoryPool, MemoryReservation, UnboundedMemoryPool,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_plan::displayable;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use lakehouse_engine::adapter::pushdown::{
    ProjectedColumn, ScanUdfs, Shards, build_scan_driving_sql,
};
use lakehouse_engine::scan::spec::{
    ColumnRef, CommonScanSpec, DeleteMechanism, FileEntry, JoinSpec, ProjectionItem, ScanSpec,
    ScanStorage, SortKey, StorageBackend, StorageProps,
};
use lakehouse_engine::scan::{
    build_join_physical_plan, build_raw_scan_physical_plan, register_files, scan_session_context,
    session_config_for_spec,
};
use lakehouse_engine::types::exasol_type::ExasolType;

use parquet::arrow::ArrowWriter;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::properties::WriterProperties;

fn write_local_parquet(dir: &std::path::Path) -> String {
    write_row_groups(dir, 100, 100)
}

/// `rows` rows of `id` and `name`, in row groups of `rows_per_group` rows.
fn write_row_groups(dir: &std::path::Path, rows: i64, rows_per_group: usize) -> String {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let path = dir.join("plan_shape.parquet");
    let file = std::fs::File::create(&path).expect("create parquet file");
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_group))
        .build();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).expect("arrow writer");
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
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");
    url::Url::from_file_path(&path)
        .expect("absolute path")
        .to_string()
}

fn single_partition_spec(file_url: String) -> ScanSpec {
    let size = std::fs::metadata(file_url.strip_prefix("file://").unwrap_or(&file_url))
        .map(|m| m.len())
        .unwrap_or(0);
    CommonScanSpec {
        projection: vec!["ID".into(), "NAME".into()],
        filter: Some(r#""ID" >= 10"#.into()),
        storage: ScanStorage::Inline(StorageBackend::S3(StorageProps {
            endpoint: "http://localhost:9000".into(),
            region: "us-east-1".into(),
            access_key: "k".into(),
            secret_key: "s".into(),
            allow_http: true,
            ..Default::default()
        })),
        ..Default::default()
    }
    .with_files(vec![FileEntry::new(file_url, size)])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_scan_plan_has_no_repartition_stage() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let file_url = write_local_parquet(dir);
    let spec = single_partition_spec(file_url);

    let ctx = SessionContext::new_with_config(session_config_for_spec(&spec));
    ctx.register_parquet("scan_target", &spec.files[0].path, Default::default())
        .await
        .expect("register local parquet");

    let plan = build_raw_scan_physical_plan(&ctx, &spec)
        .await
        .expect("build physical plan");

    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    eprintln!("=== raw-scan physical plan ===\n{rendered}\n=============================");

    for forbidden in [
        "RepartitionExec",
        "CoalescePartitionsExec",
        "SortExec",
        "AggregateExec",
    ] {
        assert!(
            !rendered.contains(forbidden),
            "single-partition raw-scan plan must not contain {forbidden}:\n{rendered}"
        );
    }

    assert!(
        rendered.contains("DataSourceExec") || rendered.contains("ParquetExec"),
        "plan must scan Parquet:\n{rendered}"
    );
    // `pushdown_filters` may fuse the predicate into the scan as `predicate=`.
    assert!(
        rendered.contains("FilterExec") || rendered.contains("predicate="),
        "plan must carry the pushed-down filter (as FilterExec or scan predicate):\n{rendered}"
    );
    assert!(
        rendered.contains("ProjectionExec") || rendered.contains("projection="),
        "plan must carry the projection:\n{rendered}"
    );

    let rows_lean = collect_rows(&ctx, &spec).await;

    let baseline_config = SessionConfig::new()
        .with_information_schema(false)
        .with_target_partitions(4)
        .with_batch_size(8192)
        .with_parquet_pruning(false)
        .with_parquet_page_index_pruning(false)
        .set_bool("datafusion.execution.parquet.pushdown_filters", false);
    let baseline_ctx = SessionContext::new_with_config(baseline_config);
    baseline_ctx
        .register_parquet("scan_target", &spec.files[0].path, Default::default())
        .await
        .expect("register baseline parquet");
    let rows_baseline = collect_rows(&baseline_ctx, &spec).await;

    assert_eq!(
        rows_lean, rows_baseline,
        "lean repartition-free plan must produce the same rows as the un-optimized plan"
    );
}

fn write_local_parquet_with_score(dir: &std::path::Path) -> String {
    use arrow::array::Float64Array;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Float64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let path = dir.join("mixed_projection.parquet");
    let file = std::fs::File::create(&path).expect("create parquet file");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).expect("arrow writer");
    let ids: Vec<i64> = (1..=3).collect();
    let scores: Vec<f64> = vec![5.0, 10.0, 15.0];
    let names: Vec<String> = (1..=3).map(|i| format!("event-{i:02}")).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Float64Array::from(scores)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("record batch");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");
    url::Url::from_file_path(&path)
        .expect("absolute path")
        .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_scan_projects_mixed_column_and_expression_items() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let file_url = write_local_parquet_with_score(dir);

    let mut spec = single_partition_spec(file_url);
    spec.common.filter = None;
    spec.common.projection = vec![
        ProjectionItem::Column("ID".into()),
        ProjectionItem::Expr {
            expr: r#"("SCORE" * 2)"#.into(),
        },
        ProjectionItem::Expr {
            expr: r#"UPPER("NAME")"#.into(),
        },
    ];

    let ctx = SessionContext::new_with_config(session_config_for_spec(&spec));
    ctx.register_parquet("scan_target", &spec.files[0].path, Default::default())
        .await
        .expect("register local parquet");

    let plan = build_raw_scan_physical_plan(&ctx, &spec)
        .await
        .expect("mixed column+expression projection must build a valid scan plan");
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("collect");

    let mut rows: Vec<(i64, f64, String)> = Vec::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 3, "projection must emit 3 columns");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("col 0 Int64 (ID)");
        let doubled = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .expect("col 1 Float64 (score * 2)");
        let upper_col = batch.column(2);
        let upper_at: Box<dyn Fn(usize) -> String> =
            if let Some(v) = upper_col.as_any().downcast_ref::<StringViewArray>() {
                Box::new(move |i| v.value(i).to_string())
            } else if let Some(s) = upper_col.as_any().downcast_ref::<StringArray>() {
                Box::new(move |i| s.value(i).to_string())
            } else {
                panic!(
                    "col 2 must be a string array, got {:?}",
                    upper_col.data_type()
                );
            };
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), doubled.value(i), upper_at(i)));
        }
    }
    rows.sort_by_key(|(id, _, _)| *id);

    assert_eq!(
        rows,
        vec![
            (1, 10.0, "EVENT-01".to_string()),
            (2, 20.0, "EVENT-02".to_string()),
            (3, 30.0, "EVENT-03".to_string()),
        ],
        "the expression columns must evaluate: score*2 and UPPER(name)"
    );
}

async fn collect_rows(ctx: &SessionContext, spec: &ScanSpec) -> Vec<(i64, String)> {
    let plan = build_raw_scan_physical_plan(ctx, spec)
        .await
        .expect("build physical plan");
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("collect");
    let mut rows: Vec<(i64, String)> = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("col 0 Int64");
        let name_col = batch.column(1);
        let name_at: Box<dyn Fn(usize) -> String> =
            if let Some(v) = name_col.as_any().downcast_ref::<StringViewArray>() {
                Box::new(move |i| v.value(i).to_string())
            } else if let Some(s) = name_col.as_any().downcast_ref::<StringArray>() {
                Box::new(move |i| s.value(i).to_string())
            } else {
                panic!(
                    "col 1 must be a string array, got {:?}",
                    name_col.data_type()
                );
            };
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), name_at(i)));
        }
    }
    rows.sort();
    rows
}

/// Scenario: Scan emits a bounded local top-N when the spec carries an order-by
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn order_by_spec_emits_bounded_topk_not_global_sort() {
    // Both SortExec display forms contain "SortExec", so the check discriminates on
    // `TopK(fetch=` versus `SortExec: expr=[`.
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let file_url = write_local_parquet(dir);

    let mut spec = single_partition_spec(file_url);
    spec.common.filter = None;
    spec.common.order_by = vec![SortKey {
        column: "ID".into(),
        ascending: false,
        nulls_last: true,
    }];
    spec.common.limit = Some(5);

    let ctx = SessionContext::new_with_config(session_config_for_spec(&spec));
    ctx.register_parquet("scan_target", &spec.files[0].path, Default::default())
        .await
        .expect("register local parquet");

    let plan = build_raw_scan_physical_plan(&ctx, &spec)
        .await
        .expect("build physical plan");
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    eprintln!(
        "=== ordered top-N physical plan ===\n{rendered}\n==================================="
    );

    assert!(
        rendered.contains("TopK(fetch="),
        "ordered top-N plan must fold ORDER BY + LIMIT into a bounded TopK:\n{rendered}"
    );
    assert!(
        !rendered.contains("SortExec: expr=["),
        "ordered top-N plan must not contain an unbounded global SortExec:\n{rendered}"
    );
}

/// Per scan leaf: its group count, and whether any of its files carries a byte range.
fn leaf_file_groups(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<(usize, bool)>) {
    if let Some(exec) = plan.downcast_ref::<DataSourceExec>() {
        let config = exec
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .expect("a scan leaf reads files");
        let cut = config
            .file_groups
            .iter()
            .any(|group| group.iter().any(|file| file.range.is_some()));
        out.push((config.file_groups.len(), cut));
    }
    for child in plan.children() {
        leaf_file_groups(child, out);
    }
}

/// Scenario: Every pushed plan shape keeps the scan's streams
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_plan_shape_keeps_the_file_groups_the_scan_built() {
    const TARGET: usize = 4;
    const UNCUT: (usize, bool) = (TARGET, false);

    let tmp = tempfile::tempdir().unwrap();
    let files: Vec<FileEntry> = (0..6)
        .map(|i| {
            let dir = tmp.path().join(format!("f{i}"));
            std::fs::create_dir(&dir).unwrap();
            let url = write_local_parquet(&dir);
            FileEntry::new(url.clone(), local_size(&url))
        })
        .collect();
    let mut base = single_partition_spec(files[0].path.clone());
    base.files = files.clone();
    base.common.tuning.df_target_partitions = TARGET;

    let mut limited = base.clone();
    limited.common.limit = Some(5);
    let mut top_n = limited.clone();
    top_n.common.order_by = vec![SortKey {
        column: "ID".into(),
        ascending: false,
        nulls_last: true,
    }];
    for (shape, spec) in [("filter", &base), ("limit", &limited), ("top-N", &top_n)] {
        let ctx = SessionContext::new_with_config(session_config_for_spec(spec));
        register_files(
            &ctx,
            "scan_target",
            spec,
            &scan_fixture::resolved_storage(spec),
        )
        .await
        .expect("register the scan");
        let plan = build_raw_scan_physical_plan(&ctx, spec)
            .await
            .expect("build the raw plan");
        let mut leaves = Vec::new();
        leaf_file_groups(&plan, &mut leaves);
        assert_eq!(leaves, [UNCUT], "{shape}");
    }

    let ctx = SessionContext::new_with_config(session_config_for_spec(&base));
    register_files(
        &ctx,
        "scan_target",
        &base,
        &scan_fixture::resolved_storage(&base),
    )
    .await
    .expect("register the scan");
    let aggregate = ctx
        .sql(r#"SELECT "name", COUNT(*) FROM scan_target WHERE "id" > 3 GROUP BY "name""#)
        .await
        .expect("plan the aggregate")
        .create_physical_plan()
        .await
        .expect("build the aggregate plan");
    let mut leaves = Vec::new();
    leaf_file_groups(&aggregate, &mut leaves);
    assert_eq!(leaves, [UNCUT], "aggregate");

    let mut join = base.clone();
    join.common.filter = None;
    join.common.projection = vec![
        ProjectionItem::Column(ColumnRef::qualified("LHS_T1", "ID")),
        ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "NAME")),
    ];
    join.common.join = Some(JoinSpec {
        files,
        condition: r#""LHS_T0"."ID" = "LHS_T1"."ID""#.into(),
        ..scan_fixture::join_spec(join.common.storage.clone())
    });
    let ctx = SessionContext::new_with_config(session_config_for_spec(&join));
    let plan = build_join_physical_plan(&ctx, &join, &scan_fixture::resolved_storage(&join))
        .await
        .expect("build the join plan");
    let mut leaves = Vec::new();
    leaf_file_groups(&plan, &mut leaves);
    assert_eq!(leaves, [UNCUT, UNCUT], "both join sides");
}

/// The largest compressed row group of a local Parquet file.
fn largest_row_group(file_url: &str) -> usize {
    let file = std::fs::File::open(file_url.strip_prefix("file://").unwrap()).unwrap();
    let reader = parquet::file::reader::SerializedFileReader::new(file).unwrap();
    parquet::file::reader::FileReader::metadata(&reader)
        .row_groups()
        .iter()
        .map(|row_group| row_group.compressed_size() as usize)
        .max()
        .unwrap()
}

/// The rows of `spec`'s pushed plan, or of `sql` over its table, each formatted, in sorted order.
async fn shape_rows(runtime: Arc<RuntimeEnv>, spec: &ScanSpec, sql: Option<&str>) -> Vec<String> {
    let ctx = scan_session_context(session_config_for_spec(spec), runtime);
    let storage = scan_fixture::resolved_storage(spec);
    let plan = if spec.common.join.is_some() {
        build_join_physical_plan(&ctx, spec, &storage)
            .await
            .unwrap()
    } else {
        register_files(&ctx, "scan_target", spec, &storage)
            .await
            .unwrap();
        match sql {
            Some(sql) => ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap(),
            None => build_raw_scan_physical_plan(&ctx, spec).await.unwrap(),
        }
    };
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap();
    let mut rows: Vec<String> = arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
        .lines()
        .map(str::to_owned)
        .collect();
    rows.sort_unstable();
    rows
}

/// A runtime whose pool reports a finite `limit` but never refuses, so the read budget binds
/// while operators never run short.
fn reported_limit(limit: usize) -> Arc<RuntimeEnv> {
    #[derive(Debug)]
    struct ReportedLimit(UnboundedMemoryPool, usize);
    impl std::fmt::Display for ReportedLimit {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "reported limit {}", self.1)
        }
    }
    impl MemoryPool for ReportedLimit {
        fn name(&self) -> &str {
            "reported limit"
        }
        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.0.grow(reservation, additional);
        }
        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.0.shrink(reservation, shrink);
        }
        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> datafusion::error::Result<()> {
            self.0.try_grow(reservation, additional)
        }
        fn reserved(&self) -> usize {
            self.0.reserved()
        }
        fn memory_limit(&self) -> MemoryLimit {
            MemoryLimit::Finite(self.1)
        }
    }
    let pool = ReportedLimit(UnboundedMemoryPool::default(), limit);
    Arc::new(
        RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(pool))
            .build()
            .unwrap(),
    )
}

/// [`shape_rows`] under a read budget of half of `limit`, failing rather than hanging when the
/// budget deadlocks.
async fn budgeted_rows(
    limit: usize,
    spec: &ScanSpec,
    sql: Option<&str>,
    shape: &str,
) -> Vec<String> {
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        shape_rows(reported_limit(limit), spec, sql),
    )
    .await
    .unwrap_or_else(|_| panic!("{shape}: the read budget deadlocked"))
}

/// Scenario: Row-group reads wait for the scan's read budget
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_plan_shape_completes_when_the_read_budget_admits_one_row_group() {
    const STREAMS: usize = 16;
    let tmp = tempfile::tempdir().unwrap();
    let files: Vec<FileEntry> = (0..4)
        .map(|i| {
            let dir = tmp.path().join(format!("f{i}"));
            std::fs::create_dir(&dir).unwrap();
            let url = write_row_groups(&dir, 40_000, 20_000);
            FileEntry::new(url.clone(), local_size(&url))
        })
        .collect();
    let dimension_dir = tmp.path().join("dimension");
    std::fs::create_dir(&dimension_dir).unwrap();
    let dimension = write_local_parquet(&dimension_dir);

    let mut filter = single_partition_spec(files[0].path.clone());
    filter.files = files.clone();
    filter.common.tuning.df_target_partitions = STREAMS;
    let mut two_conjuncts = filter.clone();
    two_conjuncts.common.filter = Some(r#""ID" >= 10 AND "NAME" LIKE 'row-1%'"#.into());
    let mut top_n = filter.clone();
    top_n.common.limit = Some(5);
    top_n.common.order_by = vec![SortKey {
        column: "ID".into(),
        ascending: false,
        nulls_last: true,
    }];
    let mut join = filter.clone();
    join.common.filter = None;
    join.common.projection = vec![
        ProjectionItem::Column(ColumnRef::qualified("LHS_T1", "ID")),
        ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "NAME")),
    ];
    join.common.join = Some(JoinSpec {
        files: vec![FileEntry::new(dimension.clone(), local_size(&dimension))],
        condition: r#""LHS_T0"."ID" = "LHS_T1"."ID""#.into(),
        ..scan_fixture::join_spec(join.common.storage.clone())
    });
    let shapes = [
        ("filter", &filter, None),
        ("two-conjunct filter", &two_conjuncts, None),
        ("top-N", &top_n, None),
        (
            "aggregate",
            &filter,
            Some(r#"SELECT COUNT(*), SUM("id") FROM scan_target"#),
        ),
        (
            "grouped aggregate",
            &filter,
            Some(r#"SELECT "id" % 10, COUNT(*) FROM scan_target GROUP BY "id" % 10"#),
        ),
        (
            "distinct",
            &filter,
            Some(r#"SELECT DISTINCT "id" % 100 FROM scan_target"#),
        ),
        ("join", &join, None),
    ];

    // Half the reported limit is the read budget, so it sits just below one row group.
    let limit = 2 * largest_row_group(&files[0].path);
    for (shape, spec, sql) in shapes {
        assert_eq!(
            budgeted_rows(limit, spec, sql, shape).await,
            shape_rows(Arc::default(), spec, sql).await,
            "{shape}"
        );
    }
    let mut limited = filter.clone();
    limited.common.limit = Some(5);
    let rows = budgeted_rows(limit, &limited, None, "limit").await;
    assert_eq!(rows.len(), 5 + 4, "limit: 5 rows and the table borders");
}

fn row_scan_spec() -> ScanSpec {
    CommonScanSpec {
        storage: ScanStorage::Inline(test_storage()),
        ..Default::default()
    }
    .with_files(Vec::new())
}

/// Scenario: Scan-driving query fans out via a nested distributor over a scalar scan UDF
#[test]
fn row_scan_fans_out_via_nested_distributor_over_scalar_scan() {
    let projection = vec![ProjectedColumn {
        item: ProjectionItem::Column("L_ORDERKEY".into()),
        exa_type: ExasolType::decimal(20, 0),
    }];
    let spec = row_scan_spec();

    let shards = Shards {
        files: vec![
            vec![("data/part-0.parquet".to_string(), 1000u64)],
            vec![("data/part-1.parquet".to_string(), 1000u64)],
        ],
        udfs: ScanUdfs::in_schema(None),
    };
    let sql = build_scan_driving_sql(&spec, &shards, &projection, None, None);

    assert!(
        sql.starts_with("SELECT LAKEHOUSE_SCAN("),
        "row scan must be driven directly by the outer scalar scan:\n{sql}"
    );
    assert!(
        sql.contains("FROM (SELECT LAKEHOUSE_DISTRIBUTE_FILES(files) FROM (VALUES"),
        "the distributor subquery must be nested inside the outer scan's FROM:\n{sql}"
    );
    assert!(
        sql.contains("AS shards(shard_key, files) GROUP BY shard_key)"),
        "GROUP BY shard_key must be nested inside the distributor, not top-level:\n{sql}"
    );
    assert!(
        !sql.contains("SELECT * FROM"),
        "row scan must not have a SELECT * materializing wrapper:\n{sql}"
    );
    assert!(
        sql.contains("data/part-0.parquet") && sql.contains("data/part-1.parquet"),
        "both shards' files must appear in the distributor's VALUES list:\n{sql}"
    );
}

#[test]
fn topn_order_by_limit_attaches_to_outer_scalar_select() {
    let projection = vec![ProjectedColumn {
        item: ProjectionItem::Column("L_EXTENDEDPRICE".into()),
        exa_type: ExasolType::decimal(18, 2),
    }];
    let mut spec = row_scan_spec();
    spec.common.order_by = vec![SortKey {
        column: "L_EXTENDEDPRICE".into(),
        ascending: false,
        nulls_last: true,
    }];
    spec.common.limit = Some(20);

    let shards = Shards {
        files: vec![
            vec![("data/part-0.parquet".to_string(), 1000u64)],
            vec![("data/part-1.parquet".to_string(), 1000u64)],
        ],
        udfs: ScanUdfs::in_schema(None),
    };
    let sql = build_scan_driving_sql(&spec, &shards, &projection, Some(20), None);

    let fan_out_close = sql
        .find("GROUP BY shard_key)")
        .expect("the distributor's GROUP BY shard_key fan-out must close before ORDER BY");
    let order_by_pos = sql
        .find("ORDER BY")
        .expect("the outer scalar select must carry an ORDER BY");
    assert!(
        order_by_pos > fan_out_close,
        "ORDER BY must attach AFTER the nested distributor's fan-out closes, not inside it:\n{sql}"
    );
    assert!(
        sql.contains(r#"ORDER BY "L_EXTENDEDPRICE" DESC NULLS LAST LIMIT 20"#),
        "ORDER BY must render direction + NULL placement and precede LIMIT:\n{sql}"
    );
    assert!(
        sql.trim_end().ends_with("LIMIT 20"),
        "LIMIT must be the final clause of the outer scalar select:\n{sql}"
    );
    assert!(
        !sql.contains("SELECT * FROM"),
        "ordered top-N must not have a SELECT * materializing wrapper:\n{sql}"
    );
}

fn test_storage() -> StorageBackend {
    StorageBackend::S3(StorageProps {
        endpoint: "http://minio:9000".to_string(),
        region: "us-east-1".to_string(),
        access_key: "minioadmin".to_string(),
        secret_key: "minioadmin".to_string(),
        allow_http: true,
        ..Default::default()
    })
}

/// Scenario: Broadcast-eligible inner equi-join is planned as a broadcast fan-out
#[test]
fn broadcast_fact_side_uses_distributor_scalar_scan() {
    let join = JoinSpec {
        table_root: "s3://warehouse/lh/customer".to_string(),
        files: vec![FileEntry::new("data/cust-0.parquet", 4096)],
        condition: r#"("LHS_T0"."C_CUSTKEY" = "LHS_T1"."O_CUSTKEY")"#.to_string(),
        ..scan_fixture::join_spec(ScanStorage::Inline(test_storage()))
    };

    let spec = CommonScanSpec {
        table_root: "s3://warehouse/lh/orders".to_string(),
        projection: vec![
            ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "C_NAME")),
            ProjectionItem::Column(ColumnRef::qualified("LHS_T1", "O_ORDERDATE")),
        ],
        join: Some(join),
        storage: ScanStorage::Inline(test_storage()),
        ..Default::default()
    }
    .with_files(vec![]);

    let shards = Shards {
        files: vec![
            vec![("data/ord-0.parquet".to_string(), 8192u64)],
            vec![("data/ord-1.parquet".to_string(), 8192u64)],
        ],
        udfs: ScanUdfs::in_schema(None),
    };
    let types = [ExasolType::varchar(100), ExasolType::Date];
    let projection: Vec<ProjectedColumn> = spec
        .common
        .projection
        .iter()
        .cloned()
        .zip(types)
        .map(|(item, exa_type)| ProjectedColumn { item, exa_type })
        .collect();
    let sql = build_scan_driving_sql(&spec, &shards, &projection, None, None);

    assert!(
        sql.starts_with("SELECT LAKEHOUSE_SCAN("),
        "broadcast join must drive the fact side through the outer ungrouped scalar scan:\n{sql}"
    );
    assert!(
        sql.contains("FROM (SELECT LAKEHOUSE_DISTRIBUTE_FILES(files) FROM (VALUES")
            && sql.contains("AS shards(shard_key, files) GROUP BY shard_key)"),
        "the fact side's GROUP BY shard_key fan-out must be nested inside the distributor subquery:\n{sql}"
    );
    assert!(
        !sql.contains("SELECT * FROM"),
        "no materializing SELECT * wrapper over the broadcast fan-out:\n{sql}"
    );
    assert!(
        sql.contains(r#"EMITS ("LHS_T0_C_NAME" VARCHAR(100), "LHS_T1_O_ORDERDATE" DATE)"#),
        "the EMITS clause must span both tables in projection order:\n{sql}"
    );
    // The common blob is a single-quoted SQL literal, so JSON keys keep raw double quotes.
    assert!(
        sql.contains(r#""join":{"#),
        "the common blob must carry a join block:\n{sql}"
    );
    assert!(
        sql.contains("data/cust-0.parquet"),
        "the dimension side's file list must ride in the common blob:\n{sql}"
    );
    assert!(
        sql.contains(r#"(\"LHS_T0\".\"C_CUSTKEY\" = \"LHS_T1\".\"O_CUSTKEY\")"#),
        "the rendered join condition must ride in the common blob:\n{sql}"
    );
    assert!(
        sql.contains(r#""join_type":"inner""#),
        "the join block must declare an inner join:\n{sql}"
    );
    assert!(
        sql.contains("data/ord-0.parquet") && sql.contains("data/ord-1.parquet"),
        "the fact side must be sharded across the VALUES work units:\n{sql}"
    );
}

fn write_multi_row_group_parquet(dir: &std::path::Path) -> String {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let path = dir.join("access_plan_pruning.parquet");
    let file = std::fs::File::create(&path).expect("create parquet file");
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(100))
        .build();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).expect("arrow writer");
    let total = 1_000i64;
    let ids: Vec<i64> = (0..total).collect();
    let names: Vec<String> = (0..total).map(|i| format!("row-{i:04}")).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("record batch");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");
    url::Url::from_file_path(&path)
        .expect("absolute path")
        .to_string()
}

/// Deletes `pos = 250`, inside a row group the pruning predicate keeps.
fn write_positional_delete_parquet(dir: &std::path::Path, data_file_url: &str) -> String {
    use std::collections::HashMap;
    let field_id_meta =
        |id: i32| HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false).with_metadata(field_id_meta(2_147_483_546)),
        Field::new("pos", DataType::Int64, false).with_metadata(field_id_meta(2_147_483_545)),
    ]));
    let path = dir.join("access_plan_pruning-delete.parquet");
    let file = std::fs::File::create(&path).expect("create delete parquet file");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).expect("arrow writer");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![data_file_url])),
            Arc::new(Int64Array::from(vec![250_i64])),
        ],
    )
    .expect("delete record batch");
    writer.write(&batch).expect("write delete batch");
    writer.close().expect("close delete writer");
    url::Url::from_file_path(&path)
        .expect("absolute path")
        .to_string()
}

fn local_size(file_url: &str) -> u64 {
    std::fs::metadata(file_url.strip_prefix("file://").unwrap_or(file_url))
        .map(|m| m.len())
        .unwrap_or(0)
}

pub(crate) fn sum_row_groups_pruned(plan: &dyn ExecutionPlan) -> usize {
    let mut total = 0;
    if let Some(metrics) = plan.metrics() {
        for metric in metrics.iter() {
            if let MetricValue::PruningMetrics {
                name,
                pruning_metrics,
            } = metric.value()
                && name == "row_groups_pruned_statistics"
            {
                total += pruning_metrics.pruned();
            }
        }
    }
    for child in plan.children() {
        total += sum_row_groups_pruned(child.as_ref());
    }
    total
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_plan_lean_and_prunes_with_access_plan() {
    // Uses `register_files`: `register_parquet` never attaches a base `ParquetAccessPlan`.
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let data_url = write_multi_row_group_parquet(dir);
    let delete_url = write_positional_delete_parquet(dir, &data_url);

    let mut spec = single_partition_spec(data_url.clone());
    spec.files = vec![FileEntry::with_deletes(
        data_url.clone(),
        local_size(&data_url),
        vec![DeleteMechanism::IcebergPositionalDelete {
            path: delete_url.clone(),
            size: local_size(&delete_url),
        }],
    )];
    spec.common.filter = Some(r#""ID" >= 200 AND "ID" < 400"#.into());

    let ctx = SessionContext::new_with_config(session_config_for_spec(&spec));
    let storage = scan_fixture::resolved_storage(&spec);
    register_files(&ctx, "scan_target", &spec, &storage)
        .await
        .expect("register production positional-delete provider");
    let plan = build_raw_scan_physical_plan(&ctx, &spec)
        .await
        .expect("build physical plan through the delete-carrying provider");

    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    eprintln!(
        "=== gate raw-scan physical plan ===\n{rendered}\n==================================="
    );
    for forbidden in ["RepartitionExec", "CoalescePartitionsExec"] {
        assert!(
            !rendered.contains(forbidden),
            "delete-carrying raw-scan plan must stay lean (no {forbidden}):\n{rendered}"
        );
    }
    assert_eq!(
        plan.output_partitioning().partition_count(),
        1,
        "delete-carrying raw-scan plan must have exactly one output partition:\n{rendered}"
    );

    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("collect delete-carrying scan");

    let pruned = sum_row_groups_pruned(plan.as_ref());
    eprintln!("row_groups_pruned_statistics (pruned) = {pruned}");
    assert!(
        pruned > 0,
        "row-group pruning must STILL occur with a base ParquetAccessPlan attached \
         (deletes must compose WITH pruning, not defeat it); pruned = {pruned}\n{rendered}"
    );

    let mut rows: Vec<i64> = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("col 0 Int64");
        for i in 0..batch.num_rows() {
            rows.push(ids.value(i));
        }
    }
    rows.sort_unstable();

    assert!(
        !rows.contains(&250),
        "the positional delete must remove id 250 (the access plan WAS applied)"
    );
    assert_eq!(
        rows.len(),
        199,
        "predicate keeps ids 200..=399 (200 rows) and the delete removes id 250 → 199 rows"
    );
    assert_eq!(*rows.first().unwrap(), 200, "lowest surviving id is 200");
    assert_eq!(*rows.last().unwrap(), 399, "highest surviving id is 399");
    let expected: Vec<i64> = (200..=399).filter(|&id| id != 250).collect();
    assert_eq!(
        rows, expected,
        "surviving rows must be exactly ids 200..=399 except the deleted 250"
    );
}
