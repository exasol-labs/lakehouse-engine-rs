# AGENTS.md

Spec-driven development with mission in: @specs/mission.md

## Testing

- E2E tests run against a live Exasol. For the local Docker suites, start the container yourself, do not ask the user.
- Tests must fail, not skip, when Exasol is unavailable.
- Connection strings must set `validateservercertificate=0`, because the Docker image uses a self-signed certificate.
- Read `specs/testing.md` before adding or changing any test or test helper. It holds the coverage rule, the testing strategy, the test code rules, the suite layout, and the ops rules for the orphan sweeps.
- E2E for behavior, simple unit tests for logic, fake servers only for fault injection.
- Run E2E tests only through their `make` target. To run the affected tests, pass filters in `E2E_TEST_ARGS`, for example `make test-e2e-lakekeeper E2E_TEST_ARGS='opa::supported_row_filter'`. A bare `cargo test` of a suite fails, because only `make` exports the ports of the checkout's stack slot (`docs/developer_guide.md`).
- Pass `--workspace` to every host `cargo test`, `cargo check`, and `cargo clippy`, for example `cargo test --workspace --lib <filter>`. Narrow a run with `--lib`, `--test <name>`, or a test-name filter, never with `-p` or `--exclude`, because another package selection compiles a second copy of the dependency graph into `target/` (`specs/testing.md` § Test tiers).

Project specifics:

- `make e2e-up test-e2e` starts the local stack and runs the E2E suite against it. In a second worktree, write `LH_STACK_SLOT := 1` (or another digit) into its gitignored `local.mk` first, so that its stack does not collide with the main checkout's (`docs/developer_guide.md`). Each suite has its own `<stack>-up` target (`specs/testing.md` § E2E suites). Use `exapump` for all Exasol and BucketFS interaction.
- `docs/` is the user reference, with `docs/index.md` as its map: installing (`install.md`, which documents `deploy/scripts/install.sh`), CONNECTION and VIRTUAL SCHEMA recipes per catalog (`catalogs.md`), properties (`tuning.md`), how each pushed-down capability executes and which forms run in Exasol SQL (`capabilities.md`), every Exasol capability with whether the adapter advertises it and a note of a few words (`capability-matrix.md`), the query-writing rules for end users that follow from what pushes down (`query-guide.md`), the result differences realistic data can hit (`semantic-differences.md`, see `specs/mission.md` Core Capability 12), and, for contributors only, the local stack and E2E setup (`developer_guide.md`). Consult it before reconstructing an install or DDL from test code.
- Reproduce a reported bug against the Docker Exasol container before fixing it. Do not trust an issue's repro, a capability list, or code inspection alone.
- Verify any claim about SQL capabilities, syntax, or pushdown reachability against a live Exasol (`EXPLAIN VIRTUAL`, a pushed query, or an E2E test). `capabilities.rs` and documentation are not evidence.
- All requirements about benchmarks live in `bench/requirements.md`. They never go into the `specs/` library.
- A stray `bench/.env` redirects `make bench` and `bench/run.sh` to a remote target, and `BENCH_TARGET=docker` alone does not undo it. Before debugging a hung bench run, move `bench/.env` aside.

## Code quality

- `make fmt-check lint` must pass before committing. CI's lint job runs the same targets.

## Workflow

- New features are tracked as GitHub issues. A human opens the issue, agents do not. Reference it in the implementing commit (`Closes #<n>`). If no issue exists, ask for one.
- PR titles follow Conventional Commits, `<type>(<scope>): <description>`, with type one of `feat`, `fix`, `chore`, `docs`, `refactor`, `test`, `perf`. The title describes the final state of the change. A plan-only PR for a new feature is still `feat(...)`.
- A plan that touches scanning, pushdown, or schema and type handling is checked against the governing Iceberg table spec or Delta Lake protocol. Quote the normative section. Fix each deviation in the same plan, or record it in the spec delta as a scoped exception. A deviation forced by an Exasol type limit (no struct, list, or map) is a named trade-off, not a gap.
- A removed property, option, or note key leaves no trace. No spec step, test, or doc names it.
- A change that adds, removes, or renames a CONNECTION field, a virtual schema property, a catalog kind, an install step, or an advertised capability updates `docs/` in the same PR (`catalogs.md`, `tuning.md`, `install.md`, or `capabilities.md` and `capability-matrix.md`). A change that pushes down more, or changes which joins are broadcast, also updates the rules in `query-guide.md`.
- Planning never opens GitHub issues. Cite an existing issue as `(#83)`, otherwise mark `(#TBD)` and list it as an open question.

## Code style

- A comment states a non-obvious why: an invariant, an external-system quirk, or a spec or issue constraint. Keep it to 1 or 2 lines. Never restate the code, narrate history, or add banners. Update or delete comments when behavior changes.
- A test implementing a spec scenario carries one `/// Scenario: <title>` line per scenario, quoting the title verbatim.
- Unit tests live in a sibling file, never in the production file: `foo.rs` declares `#[cfg(test)] #[path = "foo_tests.rs"] mod tests;`, and `foo/mod.rs` uses `foo/foo_tests.rs`. The name must match `[0-9a-zA-Z_-]+[_-]tests.rs`, or `cargo llvm-cov` counts it as production code. Test helpers live in the `_tests.rs` file without `#[cfg(test)]`. Only a test-visibility `pub use` re-export stays in the production module.
- Prefer Serena's symbolic tools (`find_symbol`, `find_referencing_symbols`, `replace_symbol_body`, `rename_symbol`) over grep, Read, and Edit for code files. Load Serena and call `initial_instructions` first.

## Architecture rules

- The Virtual Schema (VS) stays thin: query translation, pushdown analysis, parallelization planning, and result schema mapping. Execution logic lives in DataFusion.
- UDFs are stateless and disposable. They hold no cache, persist no metadata, and keep no state across calls. Two exceptions: the adapter it keeps each virtual schema's catalog client and loaded tables for the pushdown requests of one statement, keyed by the virtual schema name, because Exasol runs one adapter VM per statement. It keeps nothing across statements. The scan UDF keeps no such state. Every UDF VM process also keeps one DNS cache for its whole life (`specs/connection/dns-cache/spec.md`).
- The VS loads each table's metadata once per statement, never once per node, and passes each UDF an explicit file list. A UDF never discovers files itself.
- Each node scans only its assigned files. Assignments never overlap.
- `ScanSpec`, `FileEntry`, and `LogicalField` stay format-neutral. Widen an existing field before adding one, and never add a format-specific struct or `Option<FormatXSpec>`. Format knowledge lives in each table format's plan-time `LoadedTable`, and the scan side dispatches on field content, never on format identity.
- Once the adapter advertises a capability, Exasol delegates it fully and never re-checks it. There is no Exasol-side fallback. The adapter must generate equivalent SQL for anything within an advertised capability that it cannot push into the DataFusion scan, because omitting it returns wrong rows.
- Arrow types never cross the `.so` boundary, because Arrow `TypeId` is not stable across it. Only SDK `Value`s and the Arrow C Data Interface structs that `ctx.emit_batch` exports cross it.

## Exasol UDF behavior

Read `specs/udf-context.md` before changing the shard count or fan-out shape.

- Groups drive UDF invocations, not OS processes. A SET script's groups multiplex onto a per-node VM pool sized to the node's core count, but the scalar `LAKEHOUSE_SCAN` gets one VM per node, which scans that node's shards one after another. Per-node CPU parallelism comes from DataFusion threads, so `AUTO` sizes threads to the node's cores and `PARALLELISM_FACTOR` defaults to 1.
- Never shard on `IPROC()`. Shard on `GROUP BY shard_key` with `G = node_count × parallelism_factor`, capped at 300 (Exasol's `max_dynamic_group_count`). At or below 300 groups are distributed round-robin, above it they are hash-partitioned and unbalanced. Clamp G to between 1 and the file count. Read the node count from `ctx.node_count()`.
- `ctx.memory_limit()` returns the per-instance limit in bytes (`0` means unknown). The engine stalls new VMs at 80% of it, so size the DataFusion memory pool to about 0.6 of it.
- Stream DataFusion results one `RecordBatch` at a time and drop each batch before fetching the next. The raw scan path calls `ctx.emit_batch(&batch)`, and the partial-aggregate path converts its single row to `Vec<Value>` and calls `ctx.emit`.
- `ctx.emit` flushes at 4,000,000 bytes (`EMIT_BUFFER_LIMIT_BYTES`), not 4 MiB. Always flush at the end of `run()`.
- `MT_EMIT` is a synchronous request and reply over the SLC's ZMQ REQ socket. A short, no-retry timeout treated as fatal breaks the lockstep when the engine is slow to acknowledge, and the VM exits abnormally.
- `cleanup VM failed: VM crashed` (SQL state 22002) is an abnormal native VM exit, not necessarily OOM and not a Rust panic. Check RSS against the limit, the OS OOM killer, core dumps, and the panic log first. The engine SIGKILLs every sibling VM when one dies, so find the earliest death.
- The SLC and the `.so` must use the same `exasol-udf-sdk` version and the same rustc, or the fingerprint check fails at load.
- To capture UDF output, set `ALTER SESSION SET SCRIPT_OUTPUT_ADDRESS = '<host>:<port>'` to a listener the cluster nodes can reach. `%udf_debug_level debug` in the script source enables SLC tracing. The redirect destabilizes multi-leg join queries, so diagnose those with single-leg repros.

## Data types

Exasol has no arrays, lists, structs, or maps. `specs/scan-types/type-mapping/spec.md` owns the mapping. Two rules are easy to miss:

- Iceberg `timestamptz` maps to plain `TIMESTAMP`, because Exasol rejects `TIMESTAMP WITH LOCAL TIME ZONE` as a UDF `EMITS` type (`sqlCode 22002`).
- Types Exasol cannot hold (List, Struct, Map, Union, Binary, Duration, Time, Interval, Decimal256, and Decimal128 beyond precision 36) become `VARCHAR(2000000)` JSON, produced inside the UDF.

## Build

- Build the `.so` only with `make cross-udf-build`, inside `rust:1.100.1-trixie` (glibc 2.41, matching the SLC). A host `cargo build --release` writes a host-glibc `.so` that fails to load in Exasol. Host `cargo test` is fine.
- `crates/lakehouse-catalog` and `crates/vs-expression` compile into `crates/lakehouse-engine`'s cdylib, so one `.so` exports all three entry points.
- Pin `exasol-udf-sdk` and `exasol-udf-macros` only in the root `[workspace.dependencies]`. Enable `emit-arrow` for `ctx.emit_batch`.

## Deployment state

- The OpenTofu state of the `deploy/{data,cluster,trino,lakekeeper}-stack` stacks lives in S3, never locally. Never commit the bucket name, because it embeds the AWS account id and this repo is public. Each `providers.tf` declares an empty `backend "s3" {}`, and the real values come from a gitignored `backend.hcl` (copy `backend.hcl.example`).
- Dependent stacks also read the bucket from `var.tofu_state_bucket` in a gitignored `terraform.tfvars`.
- A local backend loses state when a disposable worktree is dropped while the AWS resources keep running. Never revert to one.
- Select the workspace with `tofu workspace select "$ENV" || tofu workspace new "$ENV"`.
- `data-stack`'s `terraform.tfvars` must set `enable_emr_serverless = true`. The default is `false`, and a bare plan or apply offers to destroy the live EMR Serverless application.
