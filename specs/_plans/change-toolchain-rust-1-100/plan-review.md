# Plan Review Findings: change-toolchain-rust-1-100

## Summary
- Axes checked: 4/4
- Total findings: 6 (Blockers: 1, Findings: 5)
- Intent Fidelity blockers: 1

Ways this plan may fail, routed below: the implementing commit has no issue to close because the agreed issue draft is missing (Intent Fidelity); a stray `1.98.1` comment survives because the requirement list is narrower than the actual grep hits (Requirement Quality); a third-party crate breaks on Rust 1.100.1 and the "only these pins" rule leaves no answer (Intent Fidelity); a rollback leaves an operator on a mismatched SLC (Feasibility).

Checked against reality: SLC v0.36.1 is the latest release and ships `lc-rust-0.36.1.tar.gz` and `lc-rust-0.36.1-aarch64.tar.gz`. `exasol-udf-sdk`, `exasol-udf-macros`, and `cargo-exasol-udf` 0.36.1 are on crates.io. The SDK 0.36.1 dependency list is identical to 0.34.0's (arrow `^60`). The `v0.34.0...v0.36.1` compare touches no SDK source. The `dtolnay/rust-toolchain` branch `1.100.1` exists (`be52e43a62bf64eb2a436df752ae83cd2f34e88b`), and so does the `rust:1.100.1-trixie` image. There are exactly 8 `dtolnay/rust-toolchain` steps. `Makefile`, `install.sh` (`resolve_engine_pinned_slc_version`), `bench/run.sh`, `e2e_harness.rs`, and the CI release notes all derive the SLC version from the `exasol-udf-sdk` pin.

## Intent Fidelity

#### [SCOPE_REDUCTION] BLOCKER
- Location: plan.md § Summary; intent.md § Interview (Q3)
- Issue: the user answered "Draft text, I approve: the agent prints a proposed issue text first, and the user approves it before the agent creates it," and rejected "mark (#TBD)". The plan still carries only "(#TBD)" in § Summary. It has no draft issue text and no open question. AGENTS.md also requires that a `(#TBD)` is "listed as an open question". As written, the implementing commit cannot carry `Closes #<n>`, and the agreed approval step is lost.
- Fix: add a `## Open Questions` section to plan.md. In it, put the proposed GitHub issue title and body (Rust SLC v0.36.1, Rust 1.100.1, the breaking SLC reinstall), mark it as awaiting the user's approval before creation, and state that the implementing commit replaces `(#TBD)` with `Closes #<n>`.

#### [INTENT_GAP] FINDINGS
- Location: intent.md § Directions; plan.md § Requirements "Rust 1.100.1 fallout"
- Issue: the scope answer is "fix only what Rust 1.100.1 itself breaks", and the plan says "no dependency other than the SDK pair changes". Neither covers a third-party crate that fails to compile, or that turns a future-incompat warning into an error, on 1.100.1. In that case the only fix is a dependency bump, which the scope rule forbids.
- Fix: add a direction to intent.md that covers this case. For example: "If a third-party crate fails on 1.100.1, bump that crate by the smallest semver-compatible version that builds, and name it in the PR body", or "stop and ask the user". Then reference that direction in the "Rust 1.100.1 fallout" row.

## Feasibility

#### [NFR_IGNORED] FINDINGS
- Location: plan.md § Impact / § Migration
- Issue: the plan describes the forward migration, but not a rollback. A user who goes back to engine 0.64.0 also has to go back to SLC 0.34.0, or every call fails with `Fingerprint mismatch`.
- Fix: add one line to § Impact. It says that a rollback runs `deploy/scripts/install.sh --lakehouse-version 0.64.0`, which resolves and installs the engine's pinned SLC 0.34.0. A manual rollback must also reinstall SLC 0.34.0.

Other dependencies: no objection, axis checked. Every external artifact in § Dependencies exists (see Summary), and the SDK's transitive dependency set is unchanged, so `Cargo.lock` moves only the `exasol-udf-*` entries.

## Requirement Quality

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Requirements "CI toolchain" and "Docs and rules"
- Issue: the rows list step names and `--toolchain` arguments, but not the version text in comments. That text includes `.github/workflows/ci.yml:38` "Built inside rust:1.98.1-trixie" and the trailing comment `# 1.98.1 branch (toolchain 1.98.1 baked into action.yml)` on all 8 `uses:` lines. No checklist step proves that nothing stale is left.
- Fix: add the `ci.yml` build-so comment and the trailing `uses:` comments to the "CI toolchain" row. Also add a Checklist step, `grep -rnI '1\.98\.1\|0\.34\.0' --exclude-dir={target,.git,_plans,_recorded,_decision} --exclude=Cargo.lock .`, with the expected result "no match".

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Requirements
- Issue: the interview fixed "engine 0.64.0 to 0.65.0". § Manual Testing expects `LAKEHOUSE_VERSION()` to return `0.65.0`, but no Requirements row bumps `crates/lakehouse-engine/Cargo.toml` `version`.
- Fix: add a Requirements row: "Engine version: `crates/lakehouse-engine/Cargo.toml` `0.64.0` → `0.65.0` (minor, feat)".

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Verification › Scenario Coverage / Checklist
- Issue: the plan offers the "existing suites" as proof that the `.so` loads in the new SLC, but it lists only the local and Lakekeeper suites. CI's `e2e-unity`, `e2e-azure`, `e2e-glue`, and `install-script-e2e` jobs also deploy the `.so` against the SLC. `install-script-e2e` is the only one that tests the claim that `install.sh` installs the matching SLC.
- Fix: add rows for the CI jobs `e2e-unity`, `e2e-azure`, `e2e-glue`, and `install-script-e2e`, with "green on the PR" as the expected result.

Testability of the remaining requirements: no objection, axis checked. Each pin row maps to one file and one value, and the build, `print-slc-version`, and version-UDF checks give pass or fail results. Background: no feature deltas exist, so no background to drift. Conflicts: `specs/architecture.md` § Constraints (lines 90-92) and `specs/packaging/*` name no version, so D1's "no delta" is consistent.

## Design Depth

no objection, axis checked: the plan adds no module, interface, or boundary. intent.md has no `ADR: yes` direction, so there is nothing to over-promote. The plan changes no architecture fact: § Constraints already states the toolchain, builder-image, and SDK-pin rules the plan follows, so no architecture delta is needed. A search of `specs/_decision` for toolchain, rustc, SLC, or fingerprint decisions finds only 077 (glibc exact match, cross-rs rejected). The plan keeps both: the builder stays on trixie with glibc 2.41, and it adds no cross-compilation.
