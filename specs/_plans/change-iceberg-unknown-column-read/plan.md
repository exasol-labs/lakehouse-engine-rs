# Plan: change-iceberg-unknown-column-read

## Summary

Stop refusing a top-level Iceberg `unknown` column. It reads as an all-NULL `VARCHAR(2000000)` column, and after a promotion and `REFRESH` it reads NULL from older files and stored values from newer ones (#356).

## Context

- Iceberg v3 defines `unknown` as an optional, never-stored type that reads as `null`, and allows promoting it to any type.
- The pinned iceberg-rust now has `PrimitiveType::Unknown` (apache/iceberg-rust#2581), so such a table loads. The type mapping already maps it to `VARCHAR(2000000)` and `Utf8`.
- `refused_primitive_cause` in `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg.rs` still refuses the column at declaration, so a query reading it fails.
- The scan's absent-field NULL fill (`scan-read-path/scan-execution-field-id-projection-absent-fields`) already reads a column missing from a file as NULL. A file that stores a Parquet null column instead is admitted under any declared type by `scan-types/type-relaxation`.
- The pushdown plans against the declared schema from the column notes, so a promotion is seen only after `REFRESH`.
- The permanent spec `file-planning/iceberg-type-promotion` holds a scenario that forbids handling `unknown`. It is removed here.
- No architecture change, so no architecture delta.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| file-planning/iceberg-type-promotion | CHANGED | `specs/_plans/change-iceberg-unknown-column-read/file-planning/iceberg-type-promotion/spec.md` |
| scan-types/type-relaxation | CHANGED | `specs/_plans/change-iceberg-unknown-column-read/scan-types/type-relaxation/spec.md` |

## Impact

- A virtual schema over an Iceberg v3 table with a top-level `unknown` column now reads the column as NULL instead of failing the query. Existing virtual schemas pick this up without `REFRESH`, because the column was already declared `VARCHAR(2000000)`.
- After a source promotion of such a column to a non-text type, a query reading it fails with the type-mismatch error until `REFRESH`.
- A nested `unknown` member stays refused.
- Not breaking.

## Implementation Tasks

1. `iceberg.rs`: `first_refused_member` owns the depth rule. Give it a `nested: bool` (false from `declaration`, true on every recursion into a struct member, list element, or map key or value) and skip `Unknown`'s refusal when `nested` is false. `refused_primitive_cause` keeps its `Unknown` arm. Fix the doc comment on `declaration`.
2. `iceberg_tests.rs`: in `iceberg_v3_types_without_an_exasol_rendering_are_refused_at_declaration`, replace the top-level `Unknown` refusal assertion with: a top-level `unknown` field is not refused and declares tag `utf8`, nullable; a struct holding an `unknown` member is refused, the reason naming the member path and `'unknown'`.
3. `crates/lakehouse-e2e/tests/common/seed.rs`: add `seed_unknown_promotion_before` and `seed_unknown_promotion_after`, built on the `seed_v3_added_columns` pattern and `rest_replace_current_schema`. Before: a v3 table `unknown_promo` with `id long required`, `u_int unknown`, `u_str unknown`, `name string`, and one appended file (ids 1 to 3) written from an Arrow batch that holds only `id` and `name`, so `u_int` and `u_str` are absent from the file as the Iceberg spec requires and the scan's absent-field NULL fill reads them. After: a REST commit that makes `u_int` `int` and `u_str` `string` (same field ids), then one appended file (ids 4 to 6) storing values for both. Reuse existing helpers; drop and recreate the table on each run.
4. `crates/lakehouse-e2e/tests/e2e_local/scan.rs`: add `e2e_unknown_column_reads_null_and_promotes` (steps in Scenario Coverage).
5. `docs/catalogs.md`: in "What is supported today", after the deletes paragraph, add: an Iceberg v3 `unknown` column reads as an all-NULL `VARCHAR(2000000)` column; after a source promotes it, run `REFRESH`, after which files written before the promotion read NULL; until then a query reading a column promoted to a non-text type fails with a type-mismatch error; a nested `unknown` member is refused by name. Add `unknown` to the list of refused types only for the nested case.
6. `crates/lakehouse-e2e/tests/e2e_local/type_relaxation.rs` module doc and any comment naming `unknown` as unreachable: update or delete (grep `unreachable` and `Unknown` across `crates/` and `specs/`).

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Assertion | `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs` (`refusal(primitive(PrimitiveType::Unknown))`) | A top-level `unknown` is no longer refused |
| Doc comment text | `iceberg.rs` `declaration` ("and `unknown` column at any depth") | Only a nested `unknown` is refused |

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| A top-level unknown column reads as an all-NULL VARCHAR column | Integration | `crates/lakehouse-e2e/tests/e2e_local/scan.rs` | `e2e_unknown_column_reads_null_and_promotes` (phase 1: seed before, create VS, assert `EXA_ALL_COLUMNS` type `VARCHAR(2000000)` for both columns, all rows NULL, `name` values, `IS NULL` count 3, `IS NOT NULL` count 0) |
| A query reading a promoted unknown column before REFRESH fails cleanly when the stored type is not text | Integration | same file | same test (phase 2: seed after, query `u_int` without REFRESH, assert the error names the column (case-insensitive match on `u_int`) and both types; `SELECT id, name` returns 6 rows; `SELECT id, u_str` returns NULL for ids 1 to 3 and the stored values for ids 4 to 6) |
| A promoted unknown column reads NULL from files written before the promotion | Integration | same file | same test (phase 3: REFRESH, assert types `DECIMAL(10,0)` and `VARCHAR(2000000)`, ids 1 to 3 read NULL in both, ids 4 to 6 read stored values) |
| A nested unknown member is refused by name | Unit | `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs` | `iceberg_v3_types_without_an_exasol_rendering_are_refused_at_declaration` |
| type-relaxation Background change | None | n/a | Prose only, covered by the promotion scenario above |

Each test carries the `/// Scenario: <title>` lines of the scenarios it implements.

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| file-planning/iceberg-type-promotion | `make e2e-up`, `make cross-udf-build`, then `cargo test --workspace --test e2e_local e2e_unknown_column_reads_null_and_promotes -- --test-threads=1` | 1 passed |
| file-planning/iceberg-type-promotion | After the test, via `exapump`: `SELECT id, u_int, u_str FROM <vs>.UNKNOWN_PROMO ORDER BY id` | ids 1 to 3 NULL in both columns, ids 4 to 6 the stored values |
| scan-types/type-relaxation | Same E2E run as above | Pre-promotion rows read NULL with no cast error |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Unit test | `cargo test --workspace --lib` | 0 failures |
| E2E | `make e2e-up test-e2e` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
| Coverage | `cargo llvm-cov --workspace --lcov --output-path <scratchpad>/lcov.info` then `python3 .claude/skills/test-strategy-review/scripts/changed_line_coverage.py <scratchpad>/lcov.info` | ≥ 90% on changed lines |
