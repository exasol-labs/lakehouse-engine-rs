//! The scan's DataFusion parser limit, and the error a scan spec past it raises.

use crate::scan_fixture;
use crate::scan_fixture::WithFiles;
use crate::scan_fixture::local_files::{local_file, write_id_name_parquet};
use crate::scan_fixture::{block_on, inline_storage, small_batches};

use std::sync::Arc;

use datafusion::execution::context::SessionContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::ExecutionPlanProperties;
use exasol_udf_sdk::test_support::TestContext;
use exasol_udf_sdk::value::{ExaType, Value};
use lakehouse_engine::scan::spec::{
    AggKind, AggregatePlan, CommonScanSpec, ProjectionItem, ScanSpec,
};
use lakehouse_engine::scan::{
    CountArithmetic, ResolvedScanStorage, build_raw_scan_physical_plan, build_scan_runtime,
    register_files, run_on_runtime, run_scan_one, scan_session_context, session_config_for_spec,
};
use vs_expression::SCAN_SQL_PARSER_LIMIT;

/// `"ID" >= 0` inside `depth` pairs of parentheses, each a level of DataFusion's parser.
fn parenthesized_filter(depth: usize) -> String {
    format!("{}\"ID\" >= 0{}", "(".repeat(depth), ")".repeat(depth))
}

fn spec(file_url: &str, filter: String) -> ScanSpec {
    CommonScanSpec {
        projection: vec!["ID".into(), "NAME".into()],
        filter: Some(filter),
        storage: inline_storage(),
        tuning: small_batches(),
        ..Default::default()
    }
    .with_files(vec![local_file(file_url)])
}

fn count_star() -> Vec<AggregatePlan> {
    vec![AggregatePlan {
        kind: AggKind::Count,
        column: None,
        arg_expr: None,
    }]
}

fn scan(spec: ScanSpec, emits: &[ExaType]) -> Result<(), exasol_udf_sdk::error::UdfError> {
    let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
        TestContext::scalar(vec![Value::String(spec.to_json())]),
        emits,
    );
    let storage = scan_fixture::resolved_storage(&spec);
    block_on(run_scan_one(&mut ctx, spec, &storage, production_session))
}

/// Scenario: The scan names the cause when its SQL nests past the parser limit
#[test]
fn a_scan_sql_past_the_parser_limit_names_the_cause() {
    let tmp = tempfile::tempdir().unwrap();
    let file = write_id_name_parquet(tmp.path(), "ids.parquet", 0..10, 10);
    let raw_emits = [scaled(), scan_fixture::varchar()];

    assert!(
        scan(spec(&file, parenthesized_filter(100)), &raw_emits).is_ok(),
        "100 levels pass the scan's parser, past DataFusion's default of 51"
    );

    let past = || parenthesized_filter(SCAN_SQL_PARSER_LIMIT + 10);
    let raw = spec(&file, past());
    let mut partial = spec(&file, past());
    partial.common.aggregates = Some(count_star());
    let mut grouped = spec(&file, past());
    grouped.common.aggregates = Some(count_star());
    grouped.common.group_keys = Some(vec!["\"NAME\"".into()]);

    for (path, spec) in [
        ("DataFusion SQL error", raw),
        ("partial aggregate SQL error", partial),
        ("grouped partial aggregate SQL error", grouped),
    ] {
        let error = scan(spec, &raw_emits).unwrap_err().to_string();
        assert!(
            error.contains(path)
                && error.contains(&format!(
                    "the pushed expression nests deeper than the scan's parser limit of \
                     {SCAN_SQL_PARSER_LIMIT} levels"
                ))
                && !error.contains("RecursionLimitExceeded"),
            "{path}: {error}"
        );
    }
}

fn scaled() -> ExaType {
    scan_fixture::decimal(20, 0)
}

/// Deep enough to overflow a 2 MiB worker stack in a debug build, whose frames are several times
/// a release build's; the E2E suite runs the deepest chain, about 2,000 terms, on the release `.so`.
const CHAIN_TERMS: usize = 600;

/// The session the scan UDF builds, with its analyzer rules, over local files.
fn production_session(
    spec: &ScanSpec,
    _storage: &ResolvedScanStorage,
    _memory_limit_bytes: u64,
    _count_arithmetic: CountArithmetic,
) -> Result<SessionContext, exasol_udf_sdk::error::UdfError> {
    Ok(scan_session_context(
        session_config_for_spec(spec),
        Arc::new(RuntimeEnv::default()),
    ))
}

/// Scenario: A long operator chain computes in the scan
#[test]
fn a_deep_expression_evaluates_on_worker_partitions() {
    let tmp = tempfile::tempdir().unwrap();
    let files = [
        write_id_name_parquet(tmp.path(), "a.parquet", 0..500, 100),
        write_id_name_parquet(tmp.path(), "b.parquet", 500..1000, 100),
    ];
    let mut spec = spec(&files[0], "\"ID\" >= 990".into());
    spec.common.projection = vec![
        ProjectionItem::Column("ID".into()),
        ProjectionItem::Expr {
            // A DOUBLE chain stays nested; the scan folds an exact one into one call.
            expr: format!(
                "(CAST(\"ID\" AS DOUBLE){})",
                " + 1e0".repeat(CHAIN_TERMS - 1)
            ),
        },
    ];
    spec.files.push(local_file(&files[1]));
    spec.common.tuning.df_threads_per_udf = 4;
    spec.common.tuning.df_target_partitions = 4;

    // `execute_stream` merges a plan of several partitions in a `CoalescePartitionsExec`, which
    // polls each partition, and the projection inside it, on a worker.
    let partitions = run_on_runtime(build_scan_runtime(4).unwrap(), async {
        let storage = scan_fixture::resolved_storage(&spec);
        let ctx = production_session(&spec, &storage, 0, CountArithmetic::default()).unwrap();
        register_files(&ctx, "scan_target", &spec, &storage)
            .await
            .unwrap();
        let plan = build_raw_scan_physical_plan(&ctx, &spec).await.unwrap();
        plan.output_partitioning().partition_count()
    });
    assert!(partitions > 1, "the workers evaluate the chain");

    let mut ctx = scan_fixture::BatchCapturingCtx::declaring(
        TestContext::scalar(vec![Value::String(spec.to_json())]),
        &[scaled(), ExaType::Double],
    );
    let storage = scan_fixture::resolved_storage(&spec);
    run_on_runtime(
        build_scan_runtime(4).unwrap(),
        run_scan_one(&mut ctx, spec, &storage, production_session),
    )
    .expect("the deep chain evaluates on the scan's worker threads");
    let mut rows: Vec<(i64, f64)> = scan_fixture::id_name_rows(&ctx.into_batches())
        .into_iter()
        .map(|(id, sum)| (id, sum.parse().unwrap()))
        .collect();
    rows.sort_by_key(|(id, _)| *id);
    let expected: Vec<_> = (990..1000)
        .map(|id| (id, (id + CHAIN_TERMS as i64 - 1) as f64))
        .collect();
    assert_eq!(rows, expected);
}
