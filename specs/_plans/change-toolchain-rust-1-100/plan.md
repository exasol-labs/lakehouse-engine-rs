# Plan: change-toolchain-rust-1-100

## Summary

The engine moves to Rust SLC v0.36.1, the latest `language-container-rs` release, and with it to Rust 1.100.1. The `exasol-udf-sdk` and `exasol-udf-macros` pins, the Rust toolchain, the UDF builder image, and the CI toolchain steps change together, so the `.so` fingerprint matches the new SLC (#TBD).

## Context

- The engine pins SLC and SDK 0.34.0 and Rust 1.98.1 (`Cargo.toml`, `rust-toolchain.toml`, `Makefile` `UDF_BUILDER_IMAGE = rust:1.98.1-trixie`, and 8 `dtolnay/rust-toolchain` steps in `.github/workflows/ci.yml` and `.github/actions/e2e-setup/action.yml`).
- SLC v0.36.0 moved its toolchain to Rust 1.100.1 and its builder to `rust:1.100.1-trixie`, still on Debian trixie (glibc 2.41). v0.36.1 fixes the connect-back debug log. v0.35.0 changed only CI and docs.
- The SDK API is unchanged from 0.34.0 to 0.36.1, and `exasol-udf-sdk` 0.36.1 still depends on arrow 60, the major the workspace links.
- The SLC loads a `.so` only when its fingerprint names the same SDK version and the same rustc (`specs/architecture.md` § Constraints). A `.so` of this change does not load in an SLC 0.34.0 deployment, and the old `.so` does not load in SLC 0.36.1.
- `install.sh`, the E2E harness, `bench/run.sh`, and the CI release notes derive the SLC version from the `exasol-udf-sdk` pin, so they follow it without an edit.
- The specs and `specs/architecture.md` name no version (D1).

## Features

| Feature | Status | Spec |
|---------|--------|------|
| None | | The change keeps every specified behavior (D1) |

## Impact

- Breaking for an existing deployment: the new `.so` needs SLC v0.36.1 in BucketFS. `deploy/scripts/install.sh` installs the matching SLC with the engine. A manual install must replace the SLC too, or every script call fails with `F-UDF-CL-RUST-9001: Fingerprint mismatch`.
- A user's own UDF built with the `docs/file-tables.md` recipe for SLC 0.34.0 must be rebuilt with the updated recipe (D3).
- Contributors need Rust 1.100.1; `rust-toolchain.toml` selects it.
- A rollback to engine 0.64.0 must return to SLC 0.34.0 too: `deploy/scripts/install.sh --lakehouse-version 0.64.0` installs the engine's pinned SLC. A manual rollback must reinstall SLC 0.34.0.
- No query behavior changes.

## Requirements

| Requirement | Details |
|-------------|---------|
| Engine version | `crates/lakehouse-engine/Cargo.toml` `version` `0.64.0` → `0.65.0` (minor, feat) |
| SDK pins | Root `[workspace.dependencies]`: `exasol-udf-sdk` and `exasol-udf-macros` `0.36.1`; `Cargo.lock` updated by a build |
| Toolchain | `rust-toolchain.toml` `channel = "1.100.1"` |
| Builder image | `Makefile` `UDF_BUILDER_IMAGE ?= rust:1.100.1-trixie` |
| CI toolchain | Every `dtolnay/rust-toolchain` step pins the commit of the action's `1.100.1` branch (D2), and every `--toolchain 1.98.1`, step name, trailing `# 1.98.1 branch ...` comment on the 8 `uses:` lines, and the `ci.yml` build comment `Built inside rust:1.98.1-trixie` reads `1.100.1` |
| Rust 1.100.1 fallout | Fix new compile errors and clippy lints in place; no dependency other than the SDK pair changes, except a third-party crate that fails on 1.100.1 (D4) |
| Docs and rules | `AGENTS.md` § Build, `docs/install.md` builder line, the `docs/file-tables.md` recipe (SDK 0.36.1, `rust:1.100.1-trixie`), and the version comments in `Cargo.toml` and `crates/lakehouse-catalog/Cargo.toml` |

## Dependencies

- Rust SLC v0.36.1 release assets `lc-rust-0.36.1.tar.gz` and `lc-rust-0.36.1-aarch64.tar.gz` (`exasol-labs/language-container-rs`).
- `exasol-udf-sdk`, `exasol-udf-macros`, and `cargo-exasol-udf` 0.36.1 on crates.io.
- The `rust:1.100.1-trixie` image and the `1.100.1` branch of `dtolnay/rust-toolchain`.

## Migration

| Current | New |
|---------|-----|
| SLC and SDK 0.34.0 | SLC and SDK 0.36.1 |
| Rust 1.98.1, `rust:1.98.1-trixie` | Rust 1.100.1, `rust:1.100.1-trixie` |

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| None | | The change removes no code path |

## Verification

### Scenario Coverage

No scenario is new or changed. The existing suites are the proof: every E2E suite installs the SLC named by the `.so` fingerprint (`crates/lakehouse-e2e/tests/common/e2e_harness.rs` `SLC_VERSION`) and runs every UDF entry point against it, so a fingerprint or ABI mismatch fails them all.

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| (existing) The version UDF returns the engine version | Integration | `crates/lakehouse-e2e/tests/e2e_local/version_udf.rs` | `version_udf_returns_the_compiled_crate_version` |
| (existing) All local E2E behavior on SLC 0.36.1 | Integration | `crates/lakehouse-e2e/tests/e2e_local_test.rs` | full suite |
| (existing) All Lakekeeper E2E behavior on SLC 0.36.1 | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | full suite |
| (existing) Unity, Azure, and Glue E2E on SLC 0.36.1 | Integration | CI jobs `e2e-unity`, `e2e-azure`, `e2e-glue` | green on the PR |
| (existing) `install.sh` installs the matching SLC | Integration | CI job `install-script-e2e` | green on the PR |

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| `.so` fingerprint | `make cross-udf-build` | Exit 0, `cargo exasol-udf validate` reports the 4 UDF entry points valid |
| SLC download | `make print-slc-version` | `0.36.1` |
| `.so` loads in SLC 0.36.1 | `make e2e-up`, then `exapump sql -d 'exasol://sys:exasol@localhost:28563?tls=true&validateservercertificate=0' "SELECT LHVS.LAKEHOUSE_VERSION()"` | `0.65.0`, with no `Fingerprint mismatch` error |
| File-table recipe | Build the `docs/file-tables.md` Rust recipe as written and call it over a file table | It loads and returns each file's SHA-256 |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace --lib` and `make e2e-up test-e2e`, `make test-e2e-lakekeeper` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
| No stale pin | `grep -rnI '1\.98\.1\|0\.34\.0' --exclude-dir={target,.git,_plans,_recorded,_decision} --exclude=Cargo.lock .` | No match |

## Open Questions

- The GitHub issue: its proposed text awaits the user's approval before the agent creates it. The implementing commit then replaces `(#TBD)` with `Closes #<n>`.
