# Verification Report: add-not-null-column-report

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | A non-nullable, unrefused column note sends `isNullable: false`. Exasol reports it NOT NULL, and rows match native Exasol. The Exasol 8.29.13 E2E leg runs in CI, not locally |
| Code review | 2 findings — 2 fixed |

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
| Unit | Changed lines 7/7 = 100%. Workspace lines 93.20% |
| Integration | Not measured (E2E runs against the deployed `.so`) |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit | `cargo test --workspace --lib` | 2159 | 0 |
| Integration | `make e2e-up test-e2e` on Exasol 2025.1.16 | 458 | 0 |
| Integration | `make test-e2e-unity` on Exasol 2025.1.16 | 49 | 0 |
| Integration | `EXASOL_IMAGE=exasol/docker-db:8.29.13 make e2e-up test-e2e` | Not run locally | |

### Manual Tests

| Test | Result |
|------|--------|
| `SYS.EXA_ALL_COLUMNS` of `REFRESH_NOT_NULL_PARITY_VS`: `NN_T.ID` `false`, `NN_T.SCORE` `true`, `KEYS_T.K` `true` | ✓ |
| `EXPLAIN VIRTUAL SELECT ID FROM REFRESH_NOT_NULL_PARITY_VS.NN_T WHERE ID IS NOT NULL`: pushed filter `("ID" IS NOT NULL)` | ✓ |

## Tool Evidence

### Linter

```
make fmt-check lint: exit 0
    Checking lakehouse-e2e v0.0.0 (crates/lakehouse-e2e)
    Finished `dev` profile [unoptimized + debuginfo] target(s)
```

### Formatter

```
make fmt-check: exit 0, no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| vs-adapter | column-source-notes | A non-nullable declared column is reported NOT NULL to Exasol | `crates/lakehouse-e2e/tests/e2e_local/refresh.rs` | `non_nullable_columns_are_declared_not_null` | Pass |
| vs-adapter | column-source-notes | A non-nullable declared column is reported NOT NULL to Exasol (Delta) | `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `unity_delta_non_nullable_column_is_declared_not_null` | Pass |
| vs-adapter | column-source-notes | A non-nullable declared column is reported NOT NULL to Exasol (refused, Unity Parquet, Glue Hive) | `crates/lakehouse-engine/src/adapter/catalog_client_tests.rs` | `build_listing_virtual_tables_reports_not_null_only_for_non_nullable_unrefused_notes` | Pass |
| vs-adapter | column-source-notes | A query over a NOT NULL virtual column returns the rows native Exasol returns | `crates/lakehouse-e2e/tests/e2e_local/refresh.rs` | `not_null_column_queries_match_native_exasol` | Pass |
| file-planning | pushdown-planning-file-resolution | A declared required column that the current schema marks optional fails the query | `crates/lakehouse-e2e/tests/e2e_local/refresh.rs` | `iceberg_column_made_optional_after_refresh_fails_until_refresh` (unchanged) | Pass |

## Notes

- Task 1 (`measurement.md`): Exasol 2025.1.16 rewrites no pushdown from the NOT NULL declaration. `WHERE ID IS NULL` still reaches the adapter, whose Iceberg file pruning returns an empty result on the required field. The user chose D8: the parity scenario drops the rewrite step, and Task 6 (fold handling) does not apply.
- Exasol 8.29.13 was not run locally. The shared Docker data volume `exa-data` holds a 2025.1.16 database, which the 8.29.13 image refuses ("Please update the volume"). Replacing the volume would wipe the shared stack. CI's `E2E (8.29.x)` leg covers that version on the PR.
