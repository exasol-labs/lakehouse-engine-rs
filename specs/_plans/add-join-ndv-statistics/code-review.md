# Code Review Findings: add-join-ndv-statistics

## Summary
- Files reviewed: 33
- Total findings: 5

The new unit tests pass on the host (`cargo test --workspace --lib -- distinct_counts statistics property_counts column_statistics`: 8 passed, 0 failed). No E2E suite was run for this review.

## Findings

### crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs

#### [UNPROVEN_PRECONDITION] The empty-result case never checks that the empty result was planned
- Location: line 260 (`join_collects_counts_of_join_and_filter_columns_per_leg`), and `leg_lines` at line 115
- Issue: The scenario says every leg is asked "whichever plan serves the request: a broadcast fan-out, one fan-out per leg, or the empty result". The second assertion relies on `WHERE f.ID > 1000000` pruning every fact file so that the request plans the empty result, but only the comment states this. `leg_lines` throws away the `EXPLAIN VIRTUAL` output, so if min/max pruning keeps the file, the assertion still passes and proves nothing about the empty-result path.
- Fix: Change `leg_lines` to return `(String, Vec<String>)`, the `explain_virtual_sql` result and the lines, and update its callers. In `join_collects_counts_of_join_and_filter_columns_per_leg`, assert that the pushdown SQL of the `WHERE f.ID > 1000000` query contains `"FROM DUAL WHERE 1=0"` (the marker `e2e_local/left_join.rs` uses as `EMPTY_RELATION`) and contains no `LAKEHOUSE_SCAN`. Assert that the pushdown SQL of the `WHERE f.ID > 10` query contains `LAKEHOUSE_SCAN`.

#### [RACY_ABSENCE_CHECK] The barrier in the absence tests does not hold
- Location: line 291 (`single_table_request_logs_no_join_statistics`), line 310 (`join_statistics_are_logged_only_at_debug_level`)
- Issue: Both tests prove that a line is absent by waiting for the lines of a later join. The comment says that "once its lines arrive, every earlier request's output has too". `ScriptOutput::listen` (`common/script_output.rs` line 24) reads each accepted connection on its own thread, and every adapter call writes over its own connection. An earlier connection's bytes can therefore still be unread when the later join's two lines arrive, and `wait_for_lines` returns. A regression that logs statistics on a single-table request, or at the default level, can then pass these tests. The failure mode is a false pass, not a flaky failure.
- Fix: In `crates/lakehouse-e2e/tests/common/script_output.rs`, add `accepted` and `closed` `Arc<AtomicUsize>` counters to `ScriptOutput`. Increment `accepted` in the accept loop and `closed` after a reader thread's read loop ends. Add `pub fn wait_until_drained(&self)`, which waits, with the same 30-second deadline as `wait_for_lines`, until `closed == accepted`. In both tests, call `output.wait_until_drained()` after `wait_for_lines` and before the assertions, and replace the line-291 comment with one that names the drain as the barrier.

### crates/lakehouse-engine/src/adapter/pushdown/joins/statistics.rs

#### [DUPLICATED_DECISION] The debug-level gate repeats `telemetry_enabled`
- Location: line 35
- Issue: `if level < tracing::Level::DEBUG` restates the decision that `crate::scan::diagnostics::telemetry_enabled` already owns: debug output is written only at `DEBUG` or a more verbose level. `diagnostics_tests.rs` tests that rule. With two copies, a change to the debug threshold has to be made in both places.
- Fix: Replace `if level < tracing::Level::DEBUG {` with `if !crate::scan::diagnostics::telemetry_enabled(level) {`, and leave `each_leg_logs_one_line_with_its_alias_table_and_counts_at_debug_level_only` as it is.

### crates/lakehouse-engine/src/adapter/pushdown/joins/mod.rs

#### [PLAN_DEVIATION] The context carries no debug log, and planning writes to stderr directly
- Location: line 215; `crates/lakehouse-engine/src/adapter/pushdown/context.rs` line 25
- Issue: The plan's Requirements row "Log" says that "the pushdown context carries the debug level and the debug log". `PushdownContext` gains only `debug_level`, and `plan_join` writes each line with `writeln!(std::io::stderr(), ...)`. The behavior meets the spec, since the line goes to the script output and a failed write is ignored. The code is simpler than the plan, but the plan no longer describes it.
- Fix: In `specs/_plans/add-join-ndv-statistics/plan.md`, change the "Log" row's Details to: "The pushdown context carries the debug level. `plan_join` writes each leg's line to stderr, the script output, as the scan's telemetry does, and ignores a failed write."

### crates/lakehouse-engine/src/adapter/pushdown/format/iceberg.rs

#### [ARBITRARY_TIE_BREAK] On a v1 table, "newest" falls back to the highest snapshot id
- Location: lines 211–215 (doc comment of `statistics_distinct_counts`), line 236 (`rank`)
- Issue: Every v1 blob has sequence number 0. When the loaded snapshot has no blob for a column, the highest snapshot id wins the tie. Iceberg writers choose snapshot ids at random, so the highest id is not the newest entry. The function's doc says "the newest ... blob", and intent.md says "The newest available per column". On v1 the code picks an older entry arbitrarily, though the pick is deterministic. The spec scenario is still met, because it ranks by sequence number only.
- Fix: In the doc comment of `statistics_distinct_counts`, replace "then the highest snapshot id" with "then the highest snapshot id, an arbitrary but deterministic pick, because snapshot ids carry no order". Leave the ranking as it is.

---

Not checked: I ran none of the E2E suites (local, Unity, Glue), and I did not run `make fmt-check lint` or `make cross-udf-build`.
