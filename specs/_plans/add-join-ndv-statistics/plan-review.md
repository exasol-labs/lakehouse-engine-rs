# Plan Review Findings: add-join-ndv-statistics

## Summary
- Axes checked: 4/4
- Total findings: 8 (Blockers: 3, Findings: 5)
- Intent Fidelity blockers: 0

## Intent Fidelity

No objection, axis checked: the request "Report only NDV, but don't actually make decisions about it in the JOIN planning" maps to plan.md § Summary ("No planning decision reads them") and the scenario "Collected counts change no join plan". Every interview answer has a matching artifact: three sources (column-distinct-counts scenarios for Iceberg, Unity Catalog, Glue Hive), newest statistic per column (Iceberg sequence-number scenario), Glue Hive asks only join and filter columns (join-statistics Background and first scenario), a failed Glue call fails the query (failure scenario), parallel asking and a log line (join-statistics first and third scenarios). The docs, IAM, and `specs/testing.md` edits are each required by AGENTS.md or by the breaking IAM change. D6 keeps (#711) open for the follow-up plan, which `plan.md` § Context lists, so no part of the ask is dropped.

## Feasibility

#### [HIDDEN_DEPENDENCY] BLOCKER
- Location: `glue/glue-catalog-client/spec.md` § Scenario "Column statistics return the distinct count of each asked column"; `pushdown-joins/pushdown-planning-join-statistics/spec.md` § Background ("A leg's statistics columns are the columns of that leg that a join condition, a top-level WHERE conjunct, or a filter conjunct of an `ON` reads")
- Issue: A Glue Hive table's partition keys are not storage-descriptor columns, yet a filter on a partition key (`WHERE dt = ...`) is the common Hive query shape, so partition keys will be asked. The plan never states what `GetColumnStatisticsForTable` returns for a partition-key name, and the spike list in `plan.md` § Context covers only `bigint`, `string`, `date`, and `decimal` data columns. The delta fails the call on "an `Errors` entry with any other code" than `EntityNotFoundException`, and fails the join on any failed call. If Glue answers a partition-key name with `InvalidInputException`, as a call-level error or an `Errors` entry, every Glue Hive join that filters or joins on a partition key, which works today, starts to fail. That breaks the "report only" intent through an unverified path.
- Fix: Run `GetColumnStatisticsForTable` against the Glue E2E account with a partition-key name, alone and mixed with data columns, and record the result in `plan.md` § Context. Then add the outcome to the Glue scenario's GIVEN and THEN (for example: "a partition-key column SHALL have no count, and the call SHALL succeed", or "the client SHALL NOT ask Glue for partition-key columns"), and make the `glue_hive_join_logs_ndv_from_glue_statistics` fixture join or filter on a partition key.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: `plan.md` § Dependencies, first bullet; `intent.md` D3, D5
- Issue: Seven of the fourteen Scenario Coverage rows read the adapter log through `SCRIPT_OUTPUT_ADDRESS` during `EXPLAIN VIRTUAL`. The plan marks that path unverified and has the first task check it, but it names no fallback oracle if the adapter's output does not reach the listener. It also does not list as unverified that `%udf_debug_level` on an adapter script changes `ctx.debug_level()` in the adapter call. The SDK exposes `debug_level()` on the adapter's context, but only the scan script uses it today (`scan/mod.rs`).
- Fix: In `plan.md` § Dependencies, add the `%udf_debug_level` directive on the adapter script to the unverified first-task check. State the fallback if either check fails, for example unit tests over `TestContext::with_debug_level` for the log-line scenarios and the proxy-log or Glue-failure oracle for the asking scenarios.

## Requirement Quality

#### [REQUIREMENT_CONFLICT] BLOCKER
- Location: `glue/glue-catalog-client/spec.md` § Background (DELTA:CHANGED)
- Issue: The CHANGED Background replaces the recorded Background and omits its second bullet: "The identifier-only listing calls `GetTables` with `AttributesToGet` `NAME`. Glue then returns only each table's name and pages with `NextToken` like an unfiltered call." The recorded identifier-only listing scenario (spec line 106, "the identifier-only listing SHALL call `GetTables` with `AttributesToGet` `NAME`") depends on it. Recording the delta deletes a recorded fact that this plan does not mean to change.
- Fix: In the delta's Background block, restore the `AttributesToGet` bullet verbatim as the second bullet, so the only change from the recorded Background is the added `GetColumnStatisticsForTable` name in the first bullet.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: `file-planning/column-distinct-counts/spec.md` § Scenario "An Iceberg column takes its newest statistic at or before the loaded snapshot"
- Issue: "the blob with the highest `sequence-number` among the blobs that name it" has no tie-break. An Iceberg v1 table has no sequence numbers, so every statistics entry and the loaded snapshot carry sequence number 0, and a v1 table with statistics recomputed after a write has two candidate blobs for each column. Two blobs naming the same field within one statistics file tie as well. No test can decide which count is correct.
- Fix: Add a step that names the tie-break, for example "among blobs with equal `sequence-number`, the blob of the entry whose `snapshot-id` is the loaded snapshot SHALL win, then the later entry in the `statistics` list", and add a v1-table row to the unit test `distinct_counts_take_the_newest_blob_at_or_before_the_snapshot`.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `plan.md` § Context, "Spec check" bullet (named trade-off); `file-planning/column-distinct-counts/spec.md` § Scenario "An Iceberg column takes its newest statistic at or before the loaded snapshot"
- Issue: The named trade-off says only that "a count can describe an older snapshot". Selecting by `sequence-number` alone also admits a statistics entry computed on a snapshot of another branch (a write-audit-publish branch, for example), whose sequence number can sit below the current snapshot's while describing data that `main` never held. The Iceberg table spec ties each statistics file to one `snapshot-id` and states no reuse rule. The plan cannot check ancestry, because Lakekeeper under `snapshots=refs` omits ancestors.
- Fix: Extend the trade-off in `plan.md` § Context to name statistics from a snapshot that is not an ancestor of the loaded snapshot, and add it to `intent.md` § Directions as a named trade-off so the follow-up plan that reads NDV inherits it.

#### [BACKGROUND_DRIFT] FINDINGS
- Location: `file-planning/column-distinct-counts/spec.md` § Background, second bullet
- Issue: "an estimate, not capped at the table's row count, with no freshness attached. It never changes the rows a query returns." No scenario step tests the missing cap (D2), and the row guarantee is already a step of "Collected counts change no join plan" in the other delta. The Background states behavior that no step of this feature depends on.
- Fix: Move "not capped at the table's row count" into a THEN step of the Iceberg or Glue scenario (for example, a count above the table's row count is answered as stated) with a matching unit test row, and drop "It never changes the rows a query returns" from this Background.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `plan.md` § Verification, Scenario Coverage and the bullets under it
- Issue: Three scenario steps have no named proof. (1) "the adapter SHALL send no request to answer" in the Iceberg, Unity Catalog, and no-statistics scenarios: `specs/testing.md` § Correctness oracles requires a request count to be proved by `count_proxy_requests`, and the plan names no proxy-log count. (2) The Unity Catalog scenario covers "a Delta table and a Parquet table", but "The Unity Catalog test registers its own table with a `distinctCount` property", one table. (3) "at the default debug level the adapter ... SHALL still collect the counts" has no proof, because a default-level adapter writes nothing to read.
- Fix: In the bullets under Scenario Coverage, state that the local and Unity tests assert zero catalog requests through `count_proxy_requests` after a mark, that the Unity test registers one Delta and one Parquet table, and that `glue_hive_join_without_statistics_permission_fails` runs on an adapter script at the default debug level, so its failure proves that counts are collected without the directive.

## Design Depth

#### [ARCHITECTURE_DRIFT] BLOCKER
- Location: `plan.md` § Requirements, row "Log"; `architecture.md` § Constraints
- Issue: `plan.md` states an interface change: "The pushdown path gets access to the adapter's log, which only the adapter entry point holds today." The recorded constraint, kept unchanged in the delta, reads: "Each pushdown request builds one pushdown context from its UDF handshake and its parsed properties: the CONNECTION, the scan UDF names, the node count, the tuning values, the Exasol version, and the statement clock ... Planning reads these values only from that context." The debug level and the log come from the same UDF context, and the delta does not add them to that list, so the plan either breaks the constraint or leaves it stale.
- Fix: In `architecture.md` § Constraints, add the debug level (or the debug log) to the list of values the pushdown context carries, so the pushdown-planner's "writes them to the debug log" reads it from the pushdown context like every other UDF handshake value.

No objection on the remaining checks: `intent.md` holds no `ADR: yes` direction, so `[ADR_OVERPROMOTION]` does not apply. The ADR digest entry `format-reader-engine-owns-whole-resolution` ("The catalog client gains no method") governs the `CatalogClient` trait, and the new Glue statistics call sits on the Glue session outside that trait, as the recorded single-table load and `GetPartitions` already do, so there is no `[ADR_CONFLICT]`. The architecture delta matches the BASE hash `f0cc5608` of `specs/architecture.md`, and a section diff shows only the intended edits to Components, Data Flow, Constraints, and External Dependencies. The loaded table answering "a count per asked column, absent when unknown" keeps each source's format knowledge inside its own reader, and the existing `try_join_all` over legs in `adapter/pushdown/joins/mod.rs` makes the parallel asking feasible without a new module.
