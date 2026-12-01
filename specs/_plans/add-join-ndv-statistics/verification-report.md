# Verification Report: add-join-ndv-statistics

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | Join requests collect each leg's distinct-value counts from Iceberg metadata, Unity Catalog properties, and Glue column statistics, and log them at debug level; build, unit, local, Unity, and Glue E2E tests pass on the final code. |
| Code review | 5 findings — 5 fixed |

| Check | Status |
|-------|--------|
| Build | ✓ |
| Tests | ✓ |
| Lint | ✓ |
| Format | ✓ |
| Scenario Coverage | ✓ |
| Manual Tests | ✓ |

## Test Evidence

### Coverage

| Type | Coverage % |
|------|------------|
| Unit | not measured |
| Integration | not measured |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit | 2294 | 2294 | 0 |
| Integration | 70 | 70 | 0 |

Integration runs: local `join` filter 61 (every local join test, including the 7 `join_statistics` tests, before the review fixes), local `join_statistics` 7 (final code), Unity `unity_join_logs_ndv` 1 (final code), Glue `glue_checks_pass_against_one_provisioned_fixture` 1, which runs 15 fixture checks including `glue_hive_join_logs_ndv_from_glue_statistics` (final code).

### Manual Tests

| Test | Result |
|------|--------|
| pushdown-planning-join-statistics: `nc` listener at `10.84.0.1:9999`, `EXPLAIN VIRTUAL` of the `STATS_FACT`/`STATS_DIM` join through `LHVS_STATS` | ✓ `ndv.log` holds `LHJOINSTATS relation=LHS_T0 table=STATS_FACT K=5` and `LHJOINSTATS relation=LHS_T1 table=STATS_DIM K=20 NAME=4`; the pushdown broadcasts `LHS_T1` (`STATS_DIM`) and holds no `ndv` |
| column-distinct-counts: recomputed statistics for one column | ✓ Covered by the fixture, which runs the same `compute_table_stats(..., columns => array('k'))` after a second write; the line shows `K=20` (recomputed) and `NAME=4` (earlier entry). Not rerun by hand |
| glue-catalog-client: Glue statistics equal the logged count | ✓ Covered by the Glue check, which writes `id` 42 and `p_int` 3 with `UpdateColumnStatisticsForTable` and reads them back in the log. The assume-role failure row is dropped (see Notes) |

## Tool Evidence

### Linter

```
make fmt-check lint → exit 0 (clippy --all-targets --all-features, no warnings)
```

### Formatter

```
make fmt-check → exit 0, no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| file-planning | column-distinct-counts | An Iceberg table answers from the statistics in its loaded metadata | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `iceberg_join_logs_ndv_from_table_metadata` | Pass |
| file-planning | column-distinct-counts | An Iceberg column takes its newest statistic at or before the loaded snapshot | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `iceberg_column_takes_its_newest_statistic` | Pass |
| file-planning | column-distinct-counts | An Iceberg column takes its newest statistic at or before the loaded snapshot (absent older snapshot, blob above the snapshot, no current snapshot, v1 tie) | `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs` | `distinct_counts_take_the_newest_blob_at_or_before_the_snapshot` | Pass |
| file-planning | column-distinct-counts | An Iceberg statistics blob that states no usable count is ignored | `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs` | `distinct_counts_ignore_blobs_without_a_usable_ndv` | Pass |
| file-planning | column-distinct-counts | A Unity Catalog table answers from its table properties | `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `unity_join_logs_ndv_from_table_properties` | Pass |
| file-planning | column-distinct-counts | A Unity Catalog table answers from its table properties (property parsing) | `crates/lakehouse-engine/src/adapter/pushdown/format/unity_table_storage_tests.rs` | `property_counts_answer_each_column_named_by_a_distinct_count_property` | Pass |
| file-planning | column-distinct-counts | A Glue Hive table asks Glue for the asked columns | `crates/lakehouse-e2e/tests/e2e_glue_test.rs` | `glue_hive_join_logs_ndv_from_glue_statistics` | Pass |
| file-planning | column-distinct-counts | A table whose source holds no statistics answers no count | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `tables_without_statistics_log_no_count` | Pass |
| pushdown-joins | pushdown-planning-join-statistics | A join request collects the counts of each leg's join and filter columns | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `join_collects_counts_of_join_and_filter_columns_per_leg` | Pass |
| pushdown-joins | pushdown-planning-join-statistics | A join request collects the counts of each leg's join and filter columns (leg column selection) | `crates/lakehouse-engine/src/adapter/pushdown/joins/statistics_tests.rs` | `each_leg_asks_for_the_columns_its_join_conditions_and_filters_read`, `each_self_join_occurrence_asks_for_its_own_columns` | Pass |
| pushdown-joins | pushdown-planning-join-statistics | A request without a join collects no counts | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `single_table_request_logs_no_join_statistics` | Pass |
| pushdown-joins | pushdown-planning-join-statistics | The adapter logs the collected counts at debug level | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `join_statistics_are_logged_only_at_debug_level` | Pass |
| pushdown-joins | pushdown-planning-join-statistics | Collected counts change no join plan | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `statistics_leave_the_join_plan_to_the_byte_rules` | Pass |
| pushdown-joins | pushdown-planning-join-statistics | A failed statistics call fails the join request | `crates/lakehouse-catalog/src/glue/client_tests.rs` | `column_statistics_map_each_type_and_error_to_a_count` | Pass |
| glue | glue-catalog-client | Column statistics return the distinct count of each asked column | `crates/lakehouse-catalog/src/glue/client_tests.rs` | `column_statistics_map_each_type_and_error_to_a_count` | Pass |
| glue | glue-catalog-client | Column statistics return the distinct count of each asked column (live values) | `crates/lakehouse-e2e/tests/e2e_glue_test.rs` | `glue_hive_join_logs_ndv_from_glue_statistics` | Pass |

## Notes

- The failure scenario "A failed statistics call fails the join request" has no E2E proof. The plan's unverified dependency was false: the Glue E2E assume-role policy grants `glue:GetColumnStatisticsForTable` (a call through the role answered `EntityNotFoundException`, not `AccessDenied`). With the user's agreement, the E2E permission check was dropped. The fake Glue test proves that a denied call fails with an error naming `GetColumnStatisticsForTable` and the table, and the adapter propagates that error with no fallback, as it does for a failed `GetTable`. The scenario steps "a request over that one table without a join SHALL succeed" and "a join of Glue Iceberg tables SHALL succeed with the same credentials" have no test under denied credentials.
- The Glue tests run as checks inside `glue_checks_pass_against_one_provisioned_fixture`, the suite's one provisioned fixture, not as separate test functions.
- The "send no request" steps are proved for Iceberg REST only (proxy log: no `.stats` read, one load per table). Unity and direct storage have no proxy-count proof.
- Not verified: whether a Delta table with column mapping keys `colStats` by logical column name; the adapter matches the logical name.
- The tie-break on equal sequence numbers (v1 tables) prefers the loaded snapshot's own blob, then the highest snapshot id, which is deterministic but not chronological.
