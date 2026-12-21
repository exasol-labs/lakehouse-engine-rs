# Verification Report: change-toolchain-rust-1-100

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | The engine builds on Rust 1.100.1 against SDK 0.36.1 and loads in SLC 0.36.1. One local E2E test hits an Exasol `LOWMEMORY` abort in this local container, the same failure as on main; CI runs it |
| Code review | 1 finding — 1 fixed |

| Check | Status |
|-------|--------|
| Build | ✓ |
| Tests | ✓ (1 local environment failure, see Notes) |
| Lint | ✓ |
| Format | ✓ |
| Scenario Coverage | ✓ |
| Manual Tests | ✓ |

## Test Evidence

### Coverage

| Type | Coverage % |
|------|------------|
| Unit | not measured locally (CI `coverage` job) |
| Integration | not measured |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit (`cargo test --workspace --lib`) | 2226 | 2226 | 0 |
| Integration, local E2E (`make test-e2e`) | 496 | 495 | 0 |
| Integration, Lakekeeper E2E (`make test-e2e-lakekeeper`) | 102 | 102 | 0 |

### Manual Tests

| Test | Result |
|------|--------|
| `make cross-udf-build`: `cargo exasol-udf validate` reports `LAKEHOUSE_SCAN`, `LAKEHOUSE_ADAPTER`, `LAKEHOUSE_VERSION`, `LAKEHOUSE_EXPORT` with fingerprint `0.36.1:rustc_1.100.1__20ddd0171_2026-11-25_ — OK` | ✓ |
| `make print-slc-version` prints `0.36.1` | ✓ |
| `SELECT LHVS.LAKEHOUSE_VERSION()` on the local stack returns `0.65.0`, no fingerprint error | ✓ |
| `docs/file-tables.md` Rust recipe built as written in `rust:1.100.1-trixie`; validates with fingerprint `0.36.1:rustc_1.100.1`; `FILE_SHA256(FILE_URL)` over `FT_ROWS.DOCS` returns the true SHA-256 of all 5 files | ✓ |
| Stale-pin grep `1\.98\.1\|0\.34\.0` (plus the escaped `1\\.98\\.1` form) outside plan, archive, `target`, `.udf-tools` and `Cargo.lock` | ✓ no match |

## Tool Evidence

### Linter

```
make lint (cargo clippy --workspace ... -D warnings) on rustc 1.100.1: exit 0, no warnings
```

### Formatter

```
make fmt-check: exit 0, no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| (existing) | packaging | The version UDF returns the engine version | `crates/lakehouse-e2e/tests/e2e_local/version_udf.rs` | `version_udf_returns_the_compiled_crate_version` | Pass |
| (existing) | all | Local E2E behavior on SLC 0.36.1 | `crates/lakehouse-e2e/tests/e2e_local_test.rs` | full suite | Pass (495/496, see Notes) |
| (existing) | all | Lakekeeper E2E behavior on SLC 0.36.1 | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | full suite | Pass |
| (existing) | all | Unity, Azure, Glue E2E on SLC 0.36.1 | CI | `e2e-unity`, `e2e-azure`, `e2e-glue` | Pending CI |
| (existing) | install | `install.sh` installs the matching SLC | CI | `install-script-e2e` | Pending CI |

## Notes

- `export_partition::test_many_partitions_export_completes` fails locally: Exasol's resource manager aborts the export (`ABORT EXECUTION *** - reason: LOWMEMORY ... deleteSession: TRUE`), and the deleted session resets the WebSocket. The same test failed the same way locally on the 0.34.0 / Rust 1.98.1 build of #778 and passed in CI, so the cause is the memory of the local single-node container. CI's E2E job is the evidence for it.
- No Rust 1.100.1 fallout: no compile error, no new clippy lint, no third-party crate bump (D4 not needed). `Cargo.lock` changes only `exasol-udf-sdk`, `exasol-udf-macros`, and the engine version.
- The code review found that the CI "drop the runner's preinstalled Rust" steps still kept only `1\.98\.1` and would have uninstalled 1.100.1; they now keep `1\.100\.1`.
