# Plan Review Findings: change-identity-partition-fill-uuid-coverage

## Summary
- Axes checked: 4/4
- Total findings: 4 (Blockers: 0, Findings: 4)
- Intent Fidelity blockers: 0

## Intent Fidelity
No objection, axis checked. Each item of #710 maps to a task: the `uuid` column and `IDENT_PART_BYTES_TEXT` row (Tasks 1, 2), the E2E assertion (Task 4), the `specs/testing.md` reason (Task 5), and the `docker-compose.yml` citation (Task 6). Tasks 7 and 8 come from the interview answer "Fix all three". ADR fragment 001 stays as the interview decided. All three acceptance rows (file without the column, file with it, null partition value) are already in the fixture shape that Task 1 extends.

## Feasibility

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: plan.md § Tasks, Task 3
- Issue: "The fixture is created once per stack (`empty_table_to_fill` returns early when the table exists). Drop `e2e.ident_part_bytes` from the REST catalog before the run". That is wrong. `empty_table_to_fill` (`crates/lakehouse-e2e/tests/common/seed.rs` around line 415) returns early only when the schema field signature matches. Otherwise it drops the table and recreates it ("a populated table with a stale schema is dropped and recreated"). Adding `u` changes the signature, so the old two-column table is replaced on its own. A manual or coded drop step is unnecessary work.
- Fix: Delete Task 3 from plan.md. Optionally add one Context line saying the stale-schema check in `empty_table_to_fill` reseeds the table.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Tasks, Task 1
- Issue: Task 1 builds the value with `Uuid::from_u128(...)`, but `crates/lakehouse-e2e/Cargo.toml` declares no `uuid` dependency. The test code builds `uuid` literals elsewhere with `Literal::uuid_from_str` (seed.rs:2190) and `Datum::uuid_from_str` (seed.rs:4032).
- Fix: In Task 1, build the partition literal with `Literal::uuid_from_str("f79c3e09-677c-4bbd-a479-3f349cb785e7")`, and build the native `FixedSizeBinaryArray` from a 16-byte const array with the same bytes. Do not add a `uuid` dependency.

## Requirement Quality

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: plan.md § Tasks, Tasks 8 and 9
- Issue: Task 8 replaces only "when #340 lands" in `deploy/scripts/make_deletes_remote.py`. The same docstring sentence also says "See create_tpch_deletes.sql's header for the MOR/position-delete rationale and the apache/iceberg-rust#340 drop condition", so Task 9's `git grep` for `iceberg-rust#340` still matches line 26 and the check fails.
- Fix: Change Task 8 to rewrite the whole sentence, for example "See create_tpch_deletes.sql's header for the rationale; once iceberg-rust can commit delete files, delete this file and that .sql together.", with no `#340` left in it.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: plan.md § Tasks, Task 1
- Issue: "widen 'Spark has no `fixed`' wording only if it no longer holds" gives no pass/fail rule. With `u` added, the doc comment should also explain why Spark cannot seed the `uuid` column (Spark SQL has no `uuid` type). Otherwise the stated reason covers only two of the three columns.
- Fix: Replace that clause in Task 1 with a concrete edit: the doc comment reads "Identity-partitioned on `b binary`, `f fixed(16)`, and `u uuid`" and "Spark has no `fixed` or `uuid`". Make the same change to the comment above `IDENT_PART_BYTES_TEXT` in `identity_partition.rs` (Task 4), which says "Spark cannot author binary identity values".

## Design Depth
No objection, axis checked. The plan changes only test fixtures, comments, and test documentation. It has no production module, interface, `ADR: yes` direction, or architecture delta. It conflicts with no accepted ADR, because fragment 001's historical rejection is left as is by interview decision. The spec delta changes only the E2E scenario that the test implements, and its added "lowercase hex" clause matches the type-mapping of `uuid` to `VARCHAR(32)` (`crates/lakehouse-engine/src/types/mapping.rs`). The other tests that use this fixture (`scan.rs` binary-pruning and join tests) select only `ID`, `B`, `F` and count files, so the extra column leaves them unchanged.
