# Plan Review Findings: change-iceberg-unknown-column-read

## Summary
- Axes checked: 4/4
- Total findings: 5 (Blockers: 0, Findings: 5)
- Intent Fidelity blockers: 0

## Intent Fidelity
No objection, axis checked. The request "Read Iceberg unknown columns as NULL (#356)" and its acceptance criteria (all-NULL `VARCHAR(2000000)` column; after promotion to `int` or `string` and `REFRESH`, old files read NULL and new files read stored values; one E2E fixture seeded through the REST catalog) are each covered by a delta scenario and by the phases of `e2e_unknown_column_reads_null_and_promotes`. The nested-only refusal and the local-REST-only coverage match the interview answers. `docs/catalogs.md` is updated per the request.

## Feasibility

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: intent.md § Directions [D2]; file-planning/iceberg-type-promotion delta § feature description and Background
- Issue: The delta says the column is read "through the absent-field NULL fill" and that "Such a column is absent from every data file". But the pinned iceberg-rust maps `PrimitiveType::Unknown` to Arrow `DataType::Null` in its Arrow schema conversion, so a pre-promotion file written by the seed helper will most likely STORE the column as a Parquet null column. The E2E then exercises the type-relaxation rule "admitted for a physical `Null` column under every logical type", not the absent-field fill. D2 tolerates this but does not say which path the test proves, and the absent-field path the spec names as the mechanism may go untested.
- Fix: In intent.md, rewrite D2 to state that the iceberg-rust writer stores an `unknown` column as a Parquet null column, so the E2E proves the null-column path. Then either (a) in plan.md Task 3, write the pre-promotion file from an Arrow batch without the `u_int`/`u_str` columns so the absent-field fill is what the test proves, or (b) change the delta's feature description to "through the absent-field NULL fill, or the physical-null admission of `scan-types/type-relaxation` when a writer stores a null column".

No other objection, axis checked. The pre-REFRESH error for `int` is feasible: the recorded `scan-types/type-relaxation` spec already refuses "a numeric type under `string`" with a clean error naming the column, the declared type, and the physical type. I checked `declaration`/`first_refused_member`/`refused_primitive_cause` in `iceberg.rs`, and Task 1 is feasible as described. No NFR is touched: the change adds no credential, memory, or concurrency path.

## Requirement Quality

#### [BACKGROUND_DRIFT] FINDINGS
- Location: specs/_plans/change-iceberg-unknown-column-read/file-planning/iceberg-type-promotion/spec.md § Background
- Issue: Two bullets appear twice: "An Iceberg table's logical schema comes from its current schema, so a promoted column has its current type. `scan-types/type-relaxation` owns the scan's cast." and "Every failure returns an error, never a panic, and no error text carries a credential value." Recording would merge the duplicates into the permanent spec.
- Fix: Delete the second copy of both bullets (the last two lines of the Background delta block).

#### [COMPLETENESS_GAP] FINDINGS
- Location: intent.md § Directions [D1]; plan.md § Scenario Coverage (phase 2)
- Issue: D1 says "A promotion to `string` reads its stored values before REFRESH too". No scenario states this, and phase 2 queries only `u_int` before REFRESH. Pre-REFRESH behavior for the `string` promotion is therefore unpinned, although the same seed already makes it free to assert.
- Fix: In the pre-REFRESH scenario of the iceberg-type-promotion delta, add `* *AND* a column promoted to `string` SHALL read NULL from files written before the promotion and its stored values from later files, before `REFRESH``. Then, in plan.md § Scenario Coverage phase 2, add a `SELECT id, u_str` assertion (ids 1 to 3 NULL, ids 4 to 6 stored values).

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Scenario Coverage, rows "A query reading a promoted unknown column before REFRESH fails cleanly" and "A nested unknown member is refused by name"
- Issue: (1) Phase 2 asserts that the error "names `U_INT`", but the type-relaxation error is raised in the scan UDF from the logical field name, which is the lowercase Iceberg name `u_int`. An uppercase match would fail. (2) The nested scenario's `*AND* the listing SHALL still declare the column, and a query on the other columns SHALL succeed` is mapped only to a unit test of the declaration's refusal reason, which cannot observe a listing or a query.
- Fix: (1) In plan.md phase 2, assert a case-insensitive match on the column name, or assert the exact case after reproducing the error against Docker Exasol. (2) In plan.md § Scenario Coverage, either point the nested scenario's second clause at the existing E2E that covers declared-but-refused columns (geometry/variant), naming that test, or drop the clause from the delta scenario, because the existing refusal scenarios already own it.

## Design Depth

#### [DESIGN_VIOLATION] FINDINGS
- Location: plan.md § Implementation Tasks 1
- Issue: Task 1 special-cases a top-level `Type::Primitive(PrimitiveType::Unknown)` in `declaration`, while `refused_primitive_cause` still returns a cause for `Unknown`. The "refused at depth > 0 only" rule is then split across two functions (information leakage: both must agree on what `unknown` means). The plan does not say how `declaration` tells top level from nested. `first_refused_member` is called with `path == field.name` for the top level.
- Fix: In plan.md Task 1, name the mechanism: e.g. `declaration` drops a refusal whose `path == field.name` and whose field type is `Unknown`. Alternatively, move the depth check into `first_refused_member` (refuse `Unknown` only when `path != root`) so one function owns the rule. Then update Task 2's assertions to match.

No ADR or architecture objection, axis checked: intent.md has no `ADR: yes` direction, and the plan adds no component, boundary, interface, or dependency, so the missing architecture delta is correct.
