# Intent: change-toolchain-rust-1-100

## Interview

- Q: Which language container release should the plan target: v0.36.1, the latest (Rust 1.100.1, fixes the connect-back debug log), or v0.36.0, the first release on Rust 1.100.1?
  A: v0.36.1: the latest release, Rust 1.100.1 plus the connect-back debug-log fix, SDK API unchanged from 0.34.0.
  Rejected: v0.36.0.
- Q: A `.so` built for SLC 0.36.x does not load in a deployment that still runs SLC 0.34.0, so existing installs must reinstall the SLC with the engine. How should the engine version and the PR type treat this?
  A: feat, minor bump: PR `feat(toolchain): change toolchain rust 1 100`, engine 0.64.0 to 0.65.0, and the release notes name the required SLC, as CI already does.
  Rejected: chore with a patch bump; a breaking change with a major bump.
- Q: The project requires a GitHub issue for new work, and agents do not open issues on their own. How should the plan reference one?
  A: Draft text, I approve: the agent prints a proposed issue text first, and the user approves it before the agent creates it.
  Rejected: mark (#TBD); an issue that already exists.
- Q: What else is in scope beyond the SLC, SDK, and Rust toolchain pins?
  A: Only these pins: no other dependency upgrades, and fix only what Rust 1.100.1 itself breaks, such as new clippy lints or compile errors.
  Rejected: also refresh other workspace dependencies.

## Directions

- [D1] No spec or architecture delta; `specs/architecture.md` § Constraints keeps versions out of the specs, and its rules (SDK pinned to the SLC's version, builder image matching the SLC's rustc) still hold.
- [D2] Each CI `dtolnay/rust-toolchain` step pins the commit of that action's `1.100.1` branch, like the current `1.98.1` pin, so every job and the builder image share one rustc.
- [D3] The `docs/file-tables.md` UDF recipe moves to SDK 0.36.1 and `rust:1.100.1-trixie`, because a recipe `.so` built for the old SLC does not load in a deployment on the new one.
- [D4] If a third-party crate fails to build on Rust 1.100.1, bump only that crate, by the smallest semver-compatible version that builds, and name it in the PR body; the toolchain bump cannot ship otherwise.
