# Plan: change-identity-partition-fill-uuid-coverage

## Summary

Adds a `uuid` column to the binary identity-partition E2E fixture now that the pinned iceberg-rust writes a `uuid` partition value, and replaces the outdated "iceberg-rust has no position-delete writer" reason wherever comments and `specs/testing.md` give it (#710).

## Context

- The pinned iceberg-rust (`a7160a0`) includes apache/iceberg-rust#2916, "fix: table UUID partitions not working", so its manifest writer accepts a `uuid` partition value. Its manifest writer tests round-trip two `uuid` partition fields.
- `seed_ident_part_bytes` in `crates/lakehouse-e2e/tests/common/seed.rs` leaves `uuid` out because of that former limit. Only a unit test checks that a `uuid` identity value survives the scan-spec round trip.
- The pinned iceberg-rust has a position-delete writer (`writer/base_writer/position_delete_writer.rs`), but its transaction API offers only a fast append, which rejects any file whose content type is not data (`transaction/append.rs`). It also has no deletion-vector writer and no action that changes a column's type. Spark therefore keeps writing those fixtures.
- Five places give the old reason: `specs/testing.md` § Spark fixtures, `docker-compose.yml` (the `spark-iceberg-fixtures` comment, citing the closed apache/iceberg-rust#340), `scripts/spark-fixtures/run_fixtures.sh`, `scripts/spark-fixtures/create_tpch_deletes.sql`, and `deploy/scripts/make_deletes_remote.py`.
- Writing a `uuid`-partitioned table with the pinned version is untried. If the seed fails, implementation stops and reports (see `intent.md`).
- `empty_table_to_fill` drops and recreates a table whose schema changed, so the existing two-column `ident_part_bytes` is reseeded with no manual step.
- Reading `unknown` columns is out of scope (#356).

## Features

| Feature | Status | Spec |
|---------|--------|------|
| scan-execution-identity-partition-fill | CHANGED | `scan-read-path/scan-execution-identity-partition-fill/spec.md` |

## Impact

None. The change adds E2E coverage and corrects comments and test documentation. No production code, property, or doc under `docs/` changes.

## Tasks

1. `crates/lakehouse-e2e/tests/common/seed.rs`, `seed_ident_part_bytes`: add an optional `uuid` column `u` (field id 4) with an `identity` partition field (id 1002). Native file and first imported file carry `Literal::uuid_from_str("f79c3e09-677c-4bbd-a479-3f349cb785e7")`, as `seed.rs` builds other `uuid` literals, the null imported file `None`. The native batch gets a `FixedSizeBinaryArray` from a 16-byte const array of the same bytes. No `uuid` crate dependency. In the `E2E_IDENT_PART_BYTES_TABLE` doc comment, name all three columns (`b binary`, `f fixed(16)`, `u uuid`), say "Spark has no `fixed` or `uuid`", and delete the sentence "No `uuid` column, because iceberg-rust's manifest writer rejects a `uuid` partition value."
2. Same file: extend `IDENT_PART_BYTES_TEXT` to `[[Option<&str>; 3]; 3]` with the row `[Some("f79c3e09677c4bbda4793f349cb785e7"), Some(same), None]`, and its doc to `SELECT B, F, U`.
3. `crates/lakehouse-e2e/tests/e2e_local/identity_partition.rs`, `reconstructed_identity_values_equal_stored_values_for_every_type`: destructure `[binary, fixed, uuid]` and add `reads("U", "VARCHAR(32)", uuid)`. Change the comment above it to "Spark cannot author binary, fixed, or uuid identity values, so a Rust-seeded table covers them."
4. `specs/testing.md` § Spark fixtures, positional deletes: "Spark writes them because iceberg-rust's transaction API cannot commit delete files."
5. `docker-compose.yml`: "One-shot: Spark authors fixtures iceberg-rust cannot: it commits no delete files, writes no deletion vectors, and cannot change a column's type."
6. `scripts/spark-fixtures/run_fixtures.sh` and `scripts/spark-fixtures/create_tpch_deletes.sql` headers: replace "iceberg-rust has no position-delete writer ... (apache/iceberg-rust#340)" with "iceberg-rust's transaction API cannot commit delete files", keep the pyiceberg reason, and make the drop condition "once iceberg-rust can commit delete files".
7. `deploy/scripts/make_deletes_remote.py` docstring: rewrite the sentence to "See create_tpch_deletes.sql's header for the rationale; once iceberg-rust can commit delete files, delete this file and that .sql together.", with no `#340` left.
8. `git grep -nE 'iceberg-rust#340|position-delete writer|rejects a .uuid'` returns only `specs/_decision/001-migrate-legacy-decision-log.md` and `specs/_plans/_recorded/`.

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Comment | `crates/lakehouse-e2e/tests/common/seed.rs`, `E2E_IDENT_PART_BYTES_TABLE` doc | The `uuid` exclusion no longer applies |

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| A reconstructed identity value reads the same as a stored one for every admitted type | Integration | `crates/lakehouse-e2e/tests/e2e_local/identity_partition.rs` | `reconstructed_identity_values_equal_stored_values_for_every_type` |

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| scan-execution-identity-partition-fill | After `make e2e-up test-e2e`: `exapump sql "SELECT ID, U FROM MY_LAKEHOUSE.IDENT_PART_BYTES ORDER BY ID"` | 3 rows: `f79c3e09677c4bbda4793f349cb785e7` twice, then NULL |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace --lib` | 0 failures |
| E2E | `make e2e-up test-e2e` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
