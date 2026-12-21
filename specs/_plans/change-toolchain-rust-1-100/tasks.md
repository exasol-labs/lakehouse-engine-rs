# Tasks: change-toolchain-rust-1-100

- [x] 1. SDK pins `exasol-udf-sdk` and `exasol-udf-macros` 0.36.1 in root `Cargo.toml`; update `Cargo.lock`
- [x] 2. `rust-toolchain.toml` channel 1.100.1; `Makefile` `UDF_BUILDER_IMAGE ?= rust:1.100.1-trixie`
- [x] 3. CI: 8 `dtolnay/rust-toolchain` steps pin the `1.100.1` branch commit (D2); step names, `--toolchain`, comments
- [x] 4. Rust 1.100.1 fallout: host `cargo check`, `make fmt-check lint`, fix in place (D4 if a crate fails)
- [x] 5. Docs and rules: `AGENTS.md` § Build, `docs/install.md`, `docs/file-tables.md` recipe (D3), comments in `Cargo.toml` and `crates/lakehouse-catalog/Cargo.toml`
- [x] 6. Verification: `make cross-udf-build`, `make print-slc-version`, unit tests, local and Lakekeeper E2E, version UDF, file-table recipe, stale-pin grep
