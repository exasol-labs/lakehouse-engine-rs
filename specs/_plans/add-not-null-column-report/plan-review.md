# Plan Review Findings: add-not-null-column-report

## Summary
- Axes checked: 4/4
- Total findings: 5 (Blockers: 1, Findings: 4)
- Intent Fidelity blockers: 0

## Intent Fidelity
No blocker. Every acceptance criterion maps to a task: reporting (Tasks 2-3), refused columns (D1, Task 3 unit test), the optimization E2E (Task 4), the relaxed-column E2E (D4, Task 6), both versions (Task 1, Checklist), and the spec quotes (Background bullet). The interview approved narrowing the stale-check scenarios if Exasol folds `IS NULL`, so Task 6 is not a scope reduction.

#### [INTENT_GAP] FINDINGS
- Location: intent.md § Directions; plan.md § Tasks 1 and 4
- Issue: The acceptance criterion requires "applies at least one optimization, checked with `EXPLAIN VIRTUAL`", and the interview answer is "Whatever Exasol 8 and 2025 both apply, at least one". D5 covers only the case where a version rejects `isNullable`. No direction covers the case where both versions accept the key but no rewrite is visible in `EXPLAIN VIRTUAL` on one of them. For example, `IS NOT NULL` is dropped on 2025 but kept on 8, or the only rewrite is a fold that issues no pushdown and so has no pushed SQL to inspect.
- Fix: Add a direction to intent.md: "If Task 1 finds no rewrite that both versions show in `EXPLAIN VIRTUAL`, the plan stops and asks the user", or name the fallback evidence the user accepts (for example a per-version assertion). Reference it from Task 1.

## Feasibility
No blocker. Checked: `build_listing_virtual_tables` (`crates/lakehouse-engine/src/adapter/mod.rs`) has one caller, which serves create, refresh, and setProperties. `declare_columns` yields `Option<String>` notes, so a reparse in `column_notes.rs` fits D1. `catalog_declaration.rs` forces Parquet columns to nullable and keeps the Delta `type_json` nullability. Iceberg sets `nullable: !field.required`. The plan cites `format/iceberg.rs`, but the real path is `adapter/pushdown/format/`. No `deny_unknown_fields` exists in `vs-expression` or the pushdown model, so the `isNullable` that Exasol will echo in `involvedTables[].columns[]` does not break request parsing. The helpers the plan names exist: `explain_virtual_sql`, `native_copy_mismatch`, `iceberg_column_made_optional_after_refresh_fails_until_refresh` (which already runs `WHERE QTY IS NULL`), `unity_delta_non_nullable_declaration_of_a_nullable_column_fails`, and the `ID_NOT_NULL` fixture. CI pins 2025.1.16 and 8.29.13.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: plan.md § Tasks 1 and 4; spec delta § Scenario "A query over a NOT NULL virtual column returns the rows native Exasol returns"
- Issue: The plan assumes Exasol applies NOT NULL rewrites correctly when the virtual table is the null-producing side of a pushed-down left outer join. The mission ships broadcast left outer join pushdown. There, `r.id` is NULL for every unmatched row even though `r.id` is declared NOT NULL. If Exasol or the adapter's join/aggregate decomposition rewrites `COUNT(r.id)` to `COUNT(*)`, or folds `WHERE r.id IS NULL` (the anti-join idiom) to false, the query returns wrong rows with no stale source involved. Neither Task 1 nor the parity scenario covers a join.
- Fix: In Task 1, also measure `SELECT COUNT(r.id) FROM l LEFT JOIN r ON ...` and `SELECT l.* FROM l LEFT JOIN r ON ... WHERE r.id IS NULL`, with `r.id` required and unmatched rows present. Add both queries to the WHEN step of the parity scenario and to `not_null_column_queries_match_native_exasol`.

## Requirement Quality

#### [BACKGROUND_DRIFT] BLOCKER
- Location: specs/_plans/add-not-null-column-report/vs-adapter/column-source-notes/spec.md § Background
- Issue: The `DELTA:CHANGED` Background grows from 6 to 7 bullets. `/speq:plan`'s Short Background rule allows 3-5 bullets and says to cut a Background that has grown past this "in the same `DELTA:CHANGED` block". The new bullet also encodes requirements: "A required Iceberg field and a Delta field with `nullable` false are the non-nullable declarations. Unity Parquet, Glue Hive Parquet, and direct-storage columns are declared nullable". The Iceberg and Delta quotes justify the plan, and the acceptance criterion asks for them "in the plan", not in the permanent spec.
- Fix: Move the two normative quotes (Iceberg § Nested Types, Delta § Struct Field) into a `## Spec conformance` section of plan.md. Turn the "non-nullable declarations / declared nullable" sentence into a THEN step of the scenario "A non-nullable declared column is reported NOT NULL to Exasol". Cut the Background to at most 5 one-line bullets in the same block, for example by merging the two note-format bullets and dropping the "A pushdown still loads per query" line if no scenario step depends on it.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Task 6; plan.md § Verification › Scenario Coverage
- Issue: The fold outcome changes two recorded scenarios: "A declared required column that the current schema marks optional fails the query" and "A declared non-nullable column that the Delta log marks nullable fails the query". But their `DELTA:CHANGED` text is deferred to implementation, so this review never sees it, and the Scenario Coverage table does not list them. The fold also matters beyond staleness: `ID_NOT_NULL` is a catalog/log mismatch present at CREATE, so a folded `WHERE ID IS NULL` there hides the misconfiguration rather than stale metadata.
- Fix: Write both conditional deltas now under `specs/_plans/add-not-null-column-report/` (`file-planning/pushdown-planning-file-resolution/spec.md` and `delta/delta-table-planning-declaration-checks/spec.md`), marked in plan.md as applied only if Task 1 shows the fold. Their wording should cover the mismatch-at-CREATE case as well as relaxation after REFRESH. Add both scenarios to the Scenario Coverage table with their existing test names.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: spec delta § Scenario "A non-nullable declared column is reported NOT NULL to Exasol" (WHEN) and § Scenario "A query over a NOT NULL virtual column returns the rows native Exasol returns" (AND)
- Issue: Both scenarios put the test environment into the spec: "on Exasol 8 and on Exasol 2025". `/speq:plan` says "Specs describe the software, not its tests". The first scenario also asserts the Delta part on both versions, but Task 5 proves it only on whatever version the Unity suite runs against. The second scenario's "SHALL show a rewrite Exasol makes" has no pass/fail test until Task 1 picks the rewrite.
- Fix: Drop "on Exasol 8 and on Exasol 2025" from both scenarios and keep the version matrix in plan.md § Verification. After Task 1, name the concrete rewrite in the second scenario's AND step (for example "the pushed filter of `id IS NOT NULL` SHALL carry no `IS NOT NULL` predicate"). Until then, make plan.md state that this step is finalized from Task 1's record.

## Design Depth
No objection — axis checked. D1 keeps note parsing in `column_notes.rs`, the module that owns the column note format (architecture § Components, column-notes), and D2 adds no per-format branch, so information hiding holds. The plan has no `ADR: yes` directions and conflicts with no accepted ADR. No architecture delta is needed: the change adds one member to the existing CREATE/REFRESH data flow and changes no component, boundary, or dependency.
