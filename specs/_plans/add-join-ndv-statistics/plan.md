# Plan: add-join-ndv-statistics

## Summary

On a join request the adapter collects the estimated number of distinct values (NDV) of each leg's join and filter columns from Iceberg metadata, Unity Catalog table properties, or Glue column statistics, and writes them to its debug log. No planning decision reads them, so every join plan stays the one the byte rules choose (#711).

## Context

- Join planning decides by bytes only (`specs/pushdown-joins/`). (#711) asks for column NDV so that a later rule can choose better.
- This plan makes NDV available to the join planner and visible in the log. The rule that reads it is a follow-up plan.
- A loaded table already answers one per-reference question, its pruned file list. NDV is a second question of the same kind, with one answer shape for every source: a count per asked column, absent when unknown.
- A spike against Lakekeeper 0.13.1, the Iceberg REST fixture, AWS Glue, and a Databricks workspace measured where NDV sits and what it costs:
  - Iceberg: Spark's `compute_table_stats` writes `ndv` into the blob metadata `properties` of the table metadata `statistics` list. A `loadTable` answer and the metadata file Glue points to both carry it, so it costs no request, and the Puffin file is never read.
  - Lakekeeper under `snapshots=refs` omits ancestor snapshots and keeps every `statistics` entry. Recomputing statistics for one column creates an entry with that column only. `expire_snapshots` removes the entries of expired snapshots.
  - Unity Catalog on Databricks: 11 of 17 sampled managed Delta tables carry `spark.sql.statistics.colStats.<column>.distinctCount` in their table properties.
  - Glue Hive: `GetTable` carries no statistics. `GetColumnStatisticsForTable` takes at most 100 column names, reports a column without statistics as a per-column `EntityNotFoundException`, and returned `NumberOfDistinctValues` for `bigint`, `double`, `string`, `date`, and `decimal` columns. A partition key is answered like any other column: its count when it has statistics, a per-column `EntityNotFoundException` when it has none, alone or mixed with data columns.
  - Spark-written Iceberg statistics do not appear in Glue's own column statistics.
- Not verified:
  - What a Glue column-statistics task writes, for Hive or Iceberg tables. No role in the test account lets Glue run one, so the spike wrote Hive statistics with `UpdateColumnStatisticsForTable`.
  - Whether a Delta table with column mapping keys `colStats` by logical column name.
  - The exact wording of the Puffin spec's `ndv` property. The Iceberg table spec quotes in the deltas were read from the published spec.
- Spec check against the Iceberg table spec, Table Statistics: "Statistics are informational. A reader can choose to ignore statistics information." The plan reads the blob metadata `fields`, `sequence-number`, and `properties` as that section defines them. One named trade-off: a column takes the newest statistic at or before the loaded snapshot, so a count can describe an older snapshot. The spec ties each statistics file to one snapshot and states no rule for reuse.
- The Delta protocol defines no NDV (#711), so an OSS Unity Catalog Delta table has a count only when its properties hold one.
- The architecture changes are in `specs/_plans/add-join-ndv-statistics/architecture.md`.
- Follow-up plans:
  - `change-join-planning-use-ndv`: the decision rule that reads NDV, the cap at the row count, and the `docs/query-guide.md` rules (#711).

## Features

| Feature | Status | Spec |
|---------|--------|------|
| column-distinct-counts | NEW | `file-planning/column-distinct-counts/spec.md` |
| pushdown-planning-join-statistics | NEW | `pushdown-joins/pushdown-planning-join-statistics/spec.md` |
| glue-catalog-client | CHANGED | `glue/glue-catalog-client/spec.md` |

## Impact

- **Breaking for the `GLUE` catalog kind:** every join that reads a Glue Hive Parquet table now needs the IAM action `glue:GetColumnStatisticsForTable`. Without it the join fails with an error naming that operation. Single-table queries and joins of Glue Iceberg tables need no new action.
- A join sends one more Glue call per Glue Hive leg (one per 100 asked columns). The calls of several legs run together. Iceberg and Unity Catalog tables cost no request.
- No pushdown SQL, scan spec, join plan, or result changes.
- An adapter script deployed with `%udf_debug_level debug` writes one more log line per join leg.

## Requirements

| Requirement | Details |
|-------------|---------|
| One view | The loaded table answers the counts of asked columns as a plain map from column to count. No new wire type, and nothing enters `ScanSpec`. |
| Asking | The join planner asks each leg beside that leg's file pruning, inside the existing concurrent resolution of the legs. |
| Glue Hive | The loaded Glue Hive table keeps what it needs to call Glue per reference. The Glue session gains the statistics call. |
| Log | The pushdown context carries the debug level. `plan_join` writes each leg's line to stderr, the script output, as the scan's telemetry does, and ignores a failed write. |
| Docs | `docs/catalogs.md` lists `glue:GetColumnStatisticsForTable` under the Glue IAM actions as needed for joins over Hive Parquet tables. `docs/tuning.md` § Telemetry describes the adapter's join statistics line. `docs/query-guide.md` does not change. |
| IAM in repo | `test.env.example` names the new action for the Glue E2E key, plus `glue:UpdateColumnStatisticsForTable` for the fixture. The engine policies in `deploy/data-stack/main.tf` gain the read action. |
| `specs/testing.md` | § Correctness oracles gains the adapter debug log read through `SCRIPT_OUTPUT_ADDRESS` during `EXPLAIN VIRTUAL`. § Fixtures gains the Spark statistics fixture. |

## Dependencies

- Unverified: that the adapter's log line reaches a `SCRIPT_OUTPUT_ADDRESS` listener during `EXPLAIN VIRTUAL`. The first implementation task checks it against the local stack. `AGENTS.md` notes that the redirect destabilizes multi-leg join queries that run scans, so the tests read the log during `EXPLAIN VIRTUAL` only.
- The Glue E2E assume-role policy grants `glue:GetColumnStatisticsForTable`: a call through the role answered `EntityNotFoundException` for a missing database, not `AccessDenied`.
- The Glue E2E key accepted `GetColumnStatisticsForTable` and `UpdateColumnStatisticsForTable` in the spike.
- The Spark fixture image `exadockerci4/spark-lakehouse:4.1.1-iceberg-1` ran `compute_table_stats` in the spike.

## Dead Code Removal

None. The change adds a question to the loaded table and removes nothing.

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| An Iceberg table answers from the statistics in its loaded metadata | Integration | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `iceberg_join_logs_ndv_from_table_metadata` |
| An Iceberg column takes its newest statistic at or before the loaded snapshot | Integration | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `iceberg_column_takes_its_newest_statistic` |
| An Iceberg column takes its newest statistic at or before the loaded snapshot (older snapshot absent from the answer, blob above the loaded snapshot, no current snapshot) | Unit | `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs` | `distinct_counts_take_the_newest_blob_at_or_before_the_snapshot` |
| An Iceberg statistics blob that states no usable count is ignored | Unit | `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs` | `distinct_counts_ignore_blobs_without_a_usable_ndv` |
| A Unity Catalog table answers from its table properties | Integration | `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `unity_join_logs_ndv_from_table_properties` |
| A Glue Hive table asks Glue for the asked columns | Integration | `crates/lakehouse-e2e/tests/e2e_glue_test.rs` | `glue_hive_join_logs_ndv_from_glue_statistics`, a check of `glue_checks_pass_against_one_provisioned_fixture` |
| A table whose source holds no statistics answers no count | Integration | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `tables_without_statistics_log_no_count` |
| A join request collects the counts of each leg's join and filter columns | Integration | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `join_collects_counts_of_join_and_filter_columns_per_leg` |
| A request without a join collects no counts | Integration | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `single_table_request_logs_no_join_statistics` |
| The adapter logs the collected counts at debug level | Integration | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `join_statistics_are_logged_only_at_debug_level` |
| Collected counts change no join plan | Integration | `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs` | `statistics_leave_the_join_plan_to_the_byte_rules` |
| A failed statistics call fails the join request | Unit (fault injection) | `crates/lakehouse-catalog/src/glue/client_tests.rs` | `column_statistics_map_each_type_and_error_to_a_count` |
| Column statistics return the distinct count of each asked column | Unit | `crates/lakehouse-catalog/src/glue/client_tests.rs` | `column_statistics_map_each_type_and_error_to_a_count` |
| Column statistics return the distinct count of each asked column (live values) | Integration | `crates/lakehouse-e2e/tests/e2e_glue_test.rs` | `glue_hive_join_logs_ndv_from_glue_statistics`, a check of `glue_checks_pass_against_one_provisioned_fixture` |

- The local tests read a new Spark fixture, `scripts/spark-fixtures/create_table_statistics_fixture.sql`, with its entry in `run_fixtures.sh` and its ground truth in the harness: a small table whose statistics are computed for every column, written again, and recomputed for one column, and a larger table with statistics on its join key only.
- The log tests use one new shared helper under `crates/lakehouse-e2e/tests/common/`: a listener the Exasol container can reach, and an adapter schema of its own whose adapter script sets `%udf_debug_level debug`.
- The Glue test writes column statistics for its Hive fixture table with `UpdateColumnStatisticsForTable`, for a data column and one partition key, and its join filters on a second partition key that has none.
- The failure scenario has no E2E proof: the Glue E2E assume-role policy grants `glue:GetColumnStatisticsForTable`, so no E2E identity reads the tables while it is denied that action. A fake Glue server answering the call with `AccessDeniedException` proves the failure and its wording, and the adapter propagates the error with no fallback, as it does for a failed `GetTable`.
- The Unity Catalog test registers its own table with a `distinctCount` property.

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| pushdown-planning-join-statistics | On the Docker host: `make e2e-up`, then `nc -l -p 9999 > ndv.log &`, then `printf "ALTER SESSION SET SCRIPT_OUTPUT_ADDRESS = '10.84.0.1:9999';\nEXPLAIN VIRTUAL SELECT f.ID, d.NAME FROM LHVS_STATS.STATS_FACT f JOIN LHVS_STATS.STATS_DIM d ON f.K = d.K WHERE d.NAME = 'n1';\n" \| exapump sql -d 'exasol://sys:exasol@localhost:28563?validateservercertificate=0'`, with the `LHVS_STATS` adapter script deployed with `%udf_debug_level debug` | `ndv.log` holds one line per leg: `LHS_T0` `STATS_FACT` with a count for `K`, and `LHS_T1` `STATS_DIM` with counts for `K` and `NAME`. The pushdown SQL broadcasts `STATS_DIM`, the smaller leg by bytes, and holds no count. |
| column-distinct-counts | The same session, after `CALL rest_catalog.system.compute_table_stats(table => 'table_stats.stats_dim', columns => array('k'))` in the Spark fixture container | The `STATS_DIM` line shows the new count for `K` and the earlier count for `NAME`. |
| glue-catalog-client | `aws glue get-column-statistics-for-table --database-name <run database> --table-name <hive fixture table> --column-names <join key>`, then the join's `EXPLAIN VIRTUAL` through the Glue virtual schema with the listener set | The count in the log line equals `NumberOfDistinctValues` in the CLI answer. With the assume-role CONNECTION the `EXPLAIN VIRTUAL` fails naming `GetColumnStatisticsForTable`. |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace` | 0 failures |
| E2E local | `make e2e-up test-e2e E2E_CARGO_FLAGS=join_statistics` | 0 failures |
| E2E Unity | `make unity-up test-e2e-unity E2E_CARGO_FLAGS=unity_join_logs_ndv` | 0 failures |
| E2E Glue | `make glue-up test-e2e-glue E2E_CARGO_FLAGS=glue_checks_pass_against_one_provisioned_fixture` | 0 failures |
| Lint | `make fmt-check lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
