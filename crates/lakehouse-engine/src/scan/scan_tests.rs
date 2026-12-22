use super::test_support::{current_thread_runtime, minimal_spec};
use super::*;

#[test]
fn session_config_applies_batch_size_and_clamps_floor() {
    let mut spec = minimal_spec();
    spec.common.tuning.df_batch_size = 4096;
    let config = session_config_for_spec(&spec);
    assert_eq!(
        config.batch_size(),
        4096,
        "SessionConfig must use df_batch_size from spec"
    );

    spec.common.tuning.df_batch_size = 0;
    let config_clamped = session_config_for_spec(&spec);
    assert_eq!(
        config_clamped.batch_size(),
        1,
        "df_batch_size of 0 must be clamped to 1"
    );
}

/// `once_it_runs` says what to do when an upgraded DataFusion runs `sql`.
fn assert_datafusion_still_fails(
    ctx: &SessionContext,
    sql: &str,
    reason: &str,
    once_it_runs: &str,
) {
    match current_thread_runtime().block_on(async { ctx.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("DataFusion now runs `{sql}`: {once_it_runs}"),
        Err(e) => assert!(
            e.to_string().contains(reason),
            "`{sql}` must fail for `{reason}`, not: {e}"
        ),
    }
}

#[test]
fn datafusion_still_rejects_a_boolean_as_a_number() {
    let ctx = scan_session_context(SessionConfig::new(), Arc::default());
    for (sql, reason) in [
        (
            "SELECT CAST(b AS DECIMAL(18,0)) FROM (VALUES (true)) t(b)",
            "Unsupported CAST from Boolean to Decimal",
        ),
        ("SELECT b = 1 FROM (VALUES (true)) t(b)", "Boolean = Int64"),
    ] {
        assert_datafusion_still_fails(
            &ctx,
            sql,
            reason,
            "the scan typing's BOOLEAN_NUMBER_NODE rewrite can go (#613)",
        );
    }
}

// The two pins below use a plain session, because the scan session's own nanosecond guard could
// hide an upstream fix.
#[test]
fn datafusion_date_trunc_still_fails_outside_nanoseconds() {
    let ctx = SessionContext::new();
    for unit in ["month", "year"] {
        for value in ["9999-12-31 00:00:00", "1601-01-01 00:00:00"] {
            assert_datafusion_still_fails(
                &ctx,
                &format!(
                    "SELECT date_trunc('{unit}', arrow_cast('{value}', 'Timestamp(Microsecond, None)'))"
                ),
                "out of range",
                "apache/datafusion#27976 has landed, so vs_date_trunc can go for TIMESTAMP inputs",
            );
        }
        assert_datafusion_still_fails(
            &ctx,
            &format!("SELECT date_trunc('{unit}', DATE '9999-12-31')"),
            "Failed to cast field 'lit' from Date32 to Timestamp(ns)",
            "vs_date_trunc can go for DATE inputs too, but only if date_trunc also returns a DATE \
             for a DATE, which apache/datafusion#27976 does not change",
        );
    }
}

// If apache/datafusion#27995 lands as an opt-in setting, this test keeps passing until the setting
// is enabled here and in the scan session.
#[test]
fn datafusion_still_casts_a_timestamp_literal_to_nanoseconds() {
    let ctx = SessionContext::new();
    current_thread_runtime()
        .block_on(
            ctx.sql("CREATE TABLE t AS SELECT arrow_cast(0, 'Timestamp(Microsecond, None)') AS ts"),
        )
        .expect("the microsecond table must be created");
    for literal in [
        "TIMESTAMP '9999-12-31 00:00:00'",
        "DATE '1000-01-01'",
        "'1000-01-01T00:00:00'",
    ] {
        assert_datafusion_still_fails(
            &ctx,
            &format!("SELECT ts FROM t WHERE ts = {literal}"),
            "to Timestamp(ns)",
            "apache/datafusion#27995 has changed this comparison, so the explicit unit that \
             vs-expression's scan_sql::timestamp_literal writes can go, but only if the other \
             literals here and an uncompared TIMESTAMP '9999-12-31 00:00:00' run too",
        );
    }
}

#[test]
fn session_config_enables_parquet_pruning_flags() {
    let config = session_config_for_spec(&minimal_spec());
    let parquet = &config.options().execution.parquet;
    assert!(
        parquet.pruning,
        "row-group statistics pruning must be enabled"
    );
    assert!(
        parquet.enable_page_index,
        "page-index pruning must be enabled"
    );
    assert!(
        parquet.pushdown_filters,
        "predicate pushdown into the Parquet decode must be enabled (DataFusion defaults it off)"
    );
}

#[test]
fn session_config_uses_spec_target_partitions() {
    let mut spec = minimal_spec();
    spec.common.tuning.df_target_partitions = 4;
    let config = session_config_for_spec(&spec);
    assert_eq!(
        config.target_partitions(),
        4,
        "SessionConfig must use df_target_partitions from spec"
    );
}

#[test]
fn runtime_is_current_thread_when_threads_is_one() {
    let rt = build_scan_runtime(1).expect("runtime must build");
    assert_eq!(
        rt.handle().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread,
        "df_threads_per_udf == 1 must yield a current-thread runtime"
    );
}

#[test]
fn runtime_is_multi_thread_when_threads_exceeds_one() {
    let rt = build_scan_runtime(4).expect("runtime must build");
    assert_eq!(
        rt.handle().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::MultiThread,
        "df_threads_per_udf > 1 must yield a multi-thread runtime"
    );
}

#[test]
fn run_on_runtime_tears_down_multi_thread_runtime_with_live_background_task() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let rt = build_scan_runtime(2).expect("multi-thread runtime must build");
    let parked_started = Arc::new(AtomicBool::new(false));
    let started_in_future = parked_started.clone();

    let started_in_outer = parked_started.clone();
    let before = std::time::Instant::now();
    let result = run_on_runtime(rt, async move {
        // Host analog of the hyper pool/reaper tasks object_store keeps alive past the last poll.
        tokio::spawn(async move {
            started_in_future.store(true, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        });
        // A single `yield_now()` is flaky under a loaded scheduler; wait until the task is live.
        while !started_in_outer.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        42_u32
    });
    let elapsed = before.elapsed();

    assert_eq!(result, 42, "future result must be returned before teardown");
    assert!(
        elapsed < RUNTIME_SHUTDOWN_GRACE + std::time::Duration::from_secs(2),
        "run_on_runtime must return within the bounded grace window, took {elapsed:?}"
    );
    // Otherwise the test proves nothing.
    assert!(
        parked_started.load(Ordering::SeqCst),
        "the detached background task must have started before teardown"
    );
    // Reaching here without a process abort is the core assertion.
}

/// Scenario: Every scan error is redacted at the scan boundary
#[test]
fn run_scan_one_redacts_a_secret_from_an_unredacted_inner_error() {
    let secret = "BoundarySecret2026";
    let storage = ResolvedScanStorage::from_backends(
        spec::StorageBackend::S3(spec::StorageProps {
            secret_key: secret.into(),
            ..Default::default()
        }),
        None,
    );
    let mut ctx = exasol_udf_sdk::test_support::TestContext::scalar(vec![]);

    let error = futures::executor::block_on(run_scan_one(
        &mut ctx,
        minimal_spec(),
        &storage,
        |_, _, _, _| {
            Err(UdfError::User(format!(
                "failed to register table: {secret}"
            )))
        },
    ))
    .expect_err("the injected session failure must fail the scan");

    assert_eq!(error.to_string(), "failed to register table: [REDACTED]");
}
