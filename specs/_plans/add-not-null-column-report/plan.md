# Plan: add-not-null-column-report

## Summary

`createVirtualSchema`, `refresh`, and `setProperties` send `"isNullable": false` for each column whose note declares it non-nullable and not refused, so Exasol sees required Iceberg columns and non-nullable Delta columns as NOT NULL (#696). Every other column omits the key and stays nullable.

## Context

- Exasol treats every virtual column as nullable today, because the column JSON carries only `name`, `dataType`, and `adapterNotes` (`crates/lakehouse-engine/src/adapter/mod.rs`, `build_listing_virtual_tables`).
- Each column's note already holds `sourceType.nullable`: `!field.required` for Iceberg (`format/iceberg.rs`, `declaration`), the `type_json` nullability for a Unity Delta column, and `true` for Unity Parquet, Glue Hive Parquet, refused catalog columns, and every direct-storage column (`format/catalog_declaration.rs`, `parquet_directory.rs`).
- An Iceberg declaration of a refused column can still carry `nullable: false`, so the note's `refused` member must override it.
- Pushdown already fails a query whose non-nullable declaration the source has since relaxed: Iceberg in `file-planning/pushdown-planning-file-resolution` (scenario "A declared required column that the current schema marks optional fails the query"), Delta in `delta/delta-table-planning-declaration-checks`.
- Task 1 measured Exasol 2025.1.16 (`measurement.md`): Exasol accepts `isNullable` and rewrites no pushdown from it. `WHERE c IS NULL` still reaches the adapter, so a stale declaration still fails with the refresh error. Per D8 the parity scenario drops the rewrite step and Task 6 does not apply.
- CI runs the local E2E suite on Exasol 2025.1.16 and 8.29.13 (`.github/workflows/ci.yml`), which covers the two supported versions.
- No architecture delta: no component, boundary, or data flow changes.

## Spec Conformance

- Iceberg table spec, § Nested Types: "Each field can be either optional or required, meaning that values can (or cannot) be null." A required field is reported NOT NULL. The spec states no rule on relaxing required to optional; the existing pushdown check covers a source that does it anyway.
- Delta protocol, § Struct Field: "nullable| Boolean denoting whether this field can be null". A field with `nullable` false is reported NOT NULL.
- No deviation. A refused column is reported nullable, because a refused column reads no value.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| vs-adapter/column-source-notes | CHANGED | `specs/_plans/add-not-null-column-report/vs-adapter/column-source-notes/spec.md` |

## Impact

- A required Iceberg column (Iceberg REST and Glue Iceberg) and a non-nullable Unity Delta column appear with `COLUMN_IS_NULLABLE = FALSE` in `SYS.EXA_ALL_COLUMNS` after the next `CREATE`, `REFRESH`, or `SET PROPERTIES`. Existing virtual schemas change only at their next `REFRESH`.
- Pushed SQL and query results do not change: Exasol rewrites no pushdown from the declaration (Task 1).
- No breaking change. No property, CONNECTION field, or capability changes.

## Tasks

1. **Measure on live Exasol first.** Build the `.so`, then run a throwaway local change that adds `"isNullable": false` to required Iceberg columns, against `make e2e-up` on 2025.1.16 and on `EXASOL_IMAGE=exasol/docker-db:8.29.13`. Record per version:
   - `createVirtualSchema` accepts the key, and `SYS.EXA_ALL_COLUMNS.COLUMN_IS_NULLABLE` is `FALSE`. If either version rejects it, stop and ask the user (D5).
   - `EXPLAIN VIRTUAL` of `WHERE id IS NOT NULL`, `WHERE id IS NULL`, and `SELECT COUNT(id)`: which rewrites appear in the pushed SQL, and whether `WHERE id IS NULL` issues any pushdown. The AND step of the scenario "A query over a NOT NULL virtual column returns the rows native Exasol returns" is finalized with the concrete rewrite from this record (D6).
   - With the NOT NULL table as the null-producing side of a pushed-down left outer join and unmatched rows present: `SELECT COUNT(r.id) FROM l LEFT JOIN r ON ...` and `SELECT l.* FROM l LEFT JOIN r ON ... WHERE r.id IS NULL` match native Exasol (D7).
   - The outcome of `iceberg_column_made_optional_after_refresh_fails_until_refresh` (D4).
2. **Decide from the note.** In `crates/lakehouse-engine/src/adapter/column_notes.rs`, add `declares_not_null(note: &str) -> bool`: true only when the note parses as a `ColumnDeclaration` with `source_type.nullable == false` and `refused == None`; false on a parse failure (D1). Unit tests in `column_notes_tests.rs`: required, optional, refused-required, unreadable.
3. **Report it.** In `build_listing_virtual_tables` (`adapter/mod.rs`), set `column["isNullable"] = false` when the column's note satisfies `declares_not_null`; omit the key otherwise (D3). `refresh` (full and scoped) and `setProperties` share this builder, so no other site changes. Unit test in `catalog_client_tests.rs`: one listing with an Iceberg required, Iceberg optional, Iceberg refused-required, Unity Delta non-nullable, Unity Parquet, Glue Hive, and a direct-storage pre-encoded note; assert the `isNullable` member of each column JSON.
4. **E2E, local suite** (`crates/lakehouse-e2e/tests/e2e_local/refresh.rs`):
   - `non_nullable_columns_are_declared_not_null`: Iceberg table with required `id` and optional `score`; after `CREATE`, `REFRESH`, and `SET PROPERTIES`, `COLUMN_IS_NULLABLE` is `FALSE` for `ID` and `TRUE` for `SCORE`.
   - `not_null_column_queries_match_native_exasol`: the same table plus a native copy with `id` NOT NULL; `native_copy_mismatch` for the three queries of Task 1, and `explain_virtual_sql` asserting the rewrite(s) Task 1 found on both versions (at least one).
5. **E2E, Unity suite** (`crates/lakehouse-e2e/tests/e2e_unity_test.rs`): `unity_delta_non_nullable_column_is_declared_not_null` reads `COLUMN_IS_NULLABLE` of `ID` on the `ID_NOT_NULL` fixture (`FALSE`) and of a nullable column of the same table (`TRUE`).
6. **Only if Task 1 shows the fold:**
   - Spec deltas (`DELTA:CHANGED`) for `file-planning/pushdown-planning-file-resolution` scenario "A declared required column that the current schema marks optional fails the query" and `delta/delta-table-planning-declaration-checks` scenario "A declared non-nullable column that the Delta log marks nullable fails the query": the `IS NULL` query returns no rows until `REFRESH`, and every query that reaches the adapter still fails with the refresh message.
   - Update the two tests (`iceberg_column_made_optional_after_refresh_fails_until_refresh`, `unity_delta_non_nullable_declaration_of_a_nullable_column_fails`) to assert exactly that.
   - Add a `docs/semantic-differences.md` section "Columns relaxed to nullable after REFRESH" with the query, the native result, and the virtual-schema result.
7. **Docs.** `docs/catalogs.md`: in the Iceberg "What takes effect at `REFRESH`" list and the Unity Delta list, state that a required (non-nullable) column is declared NOT NULL, and that a source relaxation takes effect at `REFRESH`.

## Dead Code Removal

None. The change adds one helper and one JSON member, and replaces no code.

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| A non-nullable declared column is reported NOT NULL to Exasol | Integration | `crates/lakehouse-e2e/tests/e2e_local/refresh.rs` | `non_nullable_columns_are_declared_not_null` |
| A non-nullable declared column is reported NOT NULL to Exasol (Delta) | Integration | `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `unity_delta_non_nullable_column_is_declared_not_null` |
| A non-nullable declared column is reported NOT NULL to Exasol (refused and other kinds) | Unit | `crates/lakehouse-engine/src/adapter/catalog_client_tests.rs` | `build_listing_virtual_tables_reports_not_null_only_for_non_nullable_unrefused_notes` |
| A query over a NOT NULL virtual column returns the rows native Exasol returns | Integration | `crates/lakehouse-e2e/tests/e2e_local/refresh.rs` | `not_null_column_queries_match_native_exasol` |

The relaxed-column criterion stays on the existing `iceberg_column_made_optional_after_refresh_fails_until_refresh` (D4), changed only under Task 6.

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| vs-adapter/column-source-notes | `make e2e-up`, create a virtual schema over an Iceberg table with a required `id`, then `exapump` `SELECT COLUMN_NAME, COLUMN_IS_NULLABLE FROM SYS.EXA_ALL_COLUMNS WHERE COLUMN_SCHEMA = '<VS>'` | `ID` → `FALSE`, every other column → `TRUE` |
| vs-adapter/column-source-notes | `exapump` `EXPLAIN VIRTUAL SELECT ID FROM <VS>.<T> WHERE ID IS NOT NULL` | The pushed filter carries `"ID" IS NOT NULL` |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Unit tests | `cargo test --workspace --lib` | 0 failures |
| E2E (2025.1.16) | `make e2e-up test-e2e` | 0 failures |
| E2E (8.29.13) | `EXASOL_IMAGE=exasol/docker-db:8.29.13 make e2e-up test-e2e` | 0 failures |
| E2E (Unity) | `make test-e2e-unity` | 0 failures |
| Lint and format | `make fmt-check lint` | 0 errors |
| Changed-line coverage | `cargo llvm-cov --workspace --lcov --output-path <scratchpad>/lcov.info` then `python3 .claude/skills/test-strategy-review/scripts/changed_line_coverage.py <scratchpad>/lcov.info` | ≥ 90% |
