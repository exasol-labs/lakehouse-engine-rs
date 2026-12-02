# Verification Report: change-iceberg-unknown-column-read

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | A top-level Iceberg `unknown` column reads as all-NULL `VARCHAR(2000000)`, and after a promotion and `REFRESH` older files read NULL and newer files their values |
| Code review | 1 finding — 1 fixed |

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
| Unit | 100% of changed production lines (10/10 instrumented lines in `iceberg.rs`, `cargo llvm-cov --workspace`) |
| Integration | Not instrumented; the E2E suite runs against the deployed `.so` |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit | 2161 | 2161 | 0 |
| Integration | 457 | 457 | 0 |

### Manual Tests

| Test | Result |
|------|--------|
| `make cross-udf-build`, then `cargo test --workspace --features lakehouse-e2e/exasol-e2e --test e2e_local e2e_unknown_column_reads_null_and_promotes -- --test-threads=1`: 1 passed | ✓ |
| `exapump sql "SELECT id, u_int, u_str FROM UNKNOWN_PROMO_VS.UNKNOWN_PROMO ORDER BY id"`: ids 1 to 3 NULL in both columns; ids 4 to 6 read `40,s4`, `50,s5`, `60,s6` | ✓ |

## Tool Evidence

### Linter

```
cargo clippy --workspace --all-targets --all-features -- -D warnings
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 17.16s
```

### Formatter

```
make fmt-check: exit 0, no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| file-planning | iceberg-type-promotion | A top-level unknown column reads as an all-NULL VARCHAR column | `crates/lakehouse-e2e/tests/e2e_local/scan.rs` | `e2e_unknown_column_reads_null_and_promotes` | Pass |
| file-planning | iceberg-type-promotion | A query reading a promoted unknown column before REFRESH fails cleanly when the stored type is not text | `crates/lakehouse-e2e/tests/e2e_local/scan.rs` | `e2e_unknown_column_reads_null_and_promotes` | Pass |
| file-planning | iceberg-type-promotion | A promoted unknown column reads NULL from files written before the promotion | `crates/lakehouse-e2e/tests/e2e_local/scan.rs` | `e2e_unknown_column_reads_null_and_promotes` | Pass |
| file-planning | iceberg-type-promotion | A nested unknown member is refused by name | `crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs` | `iceberg_v3_types_without_an_exasol_rendering_are_refused_at_declaration` | Pass |
| scan-types | type-relaxation | Background change only | n/a | n/a | n/a |

## Notes

- The changed-line coverage script compares commits only, so it reports 0/0 on uncommitted work. The figure above reads the lcov data for the changed lines of `iceberg.rs` directly.
- Lakekeeper's handling of `unknown` is not tested; the E2E uses the local Iceberg REST catalog only, per the interview.
- The seed adds `write_data_files_with_schema` so a file can leave out columns of the current schema; the existing `write_data_files` delegates to it.
