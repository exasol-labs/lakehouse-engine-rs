# Plan: add-export-permission-check

## Summary

An export through a CONNECTION that sets `permission_check` to `LAKEKEEPER` asks Lakekeeper whether the exporting user's principal may append to the table, create it, or create its namespace, and refuses the export otherwise (`Closes #754`). It signs the writer spec, so a direct call of the writer cannot make one up. The export and the adapter validate the permission fields with the same code.

## Context

- The export refuses every CONNECTION that sets `permission_check`, so a site that uses the check needs a second CONNECTION without a policy. A user with `ALTER` on the virtual schema can point it at that CONNECTION and read every table.
- The export reads `permission_check` with its own code, so it accepts payloads that the adapter refuses, such as `"user_mapping": 42`.
- A user with the export role can call the writer directly in a `SELECT` with a forged writer spec (`docs/security.md` § Who can bypass the export script).
- A writer that creates a table takes over an existing one whose `lakehouse.export-id` property equals the ID in its writer spec. That property is readable in the table's metadata.
- Lakekeeper v0.13.1 answers `batch-check` with `allowed: false` for a missing table or namespace. The export therefore looks up the table and the namespace levels first, and asks only about objects that exist.
- In Lakekeeper v0.13.1's OpenFGA model, `can_commit` needs `modify`, and `can_create_table` and `can_create_namespace` need `create`. Both relations inherit from the parent, and `create` does not imply `modify`.
- Structural changes: `architecture.md` in this directory.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| export-permission-check | NEW | `export/export-permission-check/spec.md` |
| export-catalog-storage | CHANGED | `export/export-catalog-storage/spec.md` |

## Impact

- An export through a CONNECTION with `permission_check = 'LAKEKEEPER'` runs when the exporting user's principal holds the needed grant. It always failed before. A site no longer needs a CONNECTION without a policy for exports.
- **Breaking:** the export refuses a CONNECTION with an invalid permission field that it ignored before, such as `"user_mapping": 42` without `permission_check`. `CREATE VIRTUAL SCHEMA` already refuses the same payload.
- The CONNECTION's Lakekeeper identity needs `manage_grants`, or another grant that includes `can_read_assignments`, on each checked object. An export that may create a top-level namespace needs it on the warehouse.
- A user with only `create` on a namespace can export into a new table, but a second `EXPORT` into it is refused, also after a failed first one. Users who append need `modify`.
- An export through an `OPA_TRINO` CONNECTION stays refused, with a new error text.
- Under the check, a direct call of the writer with a handwritten writer spec is refused. Without the check, direct calls work as before.
- A CONNECTION password that changes while a checked export runs fails the writers that start afterwards.
- Each export sends one `batch-check` plus one per writer. An export through a CONNECTION without `permission_check` sends none.

## Requirements

| Requirement | Details |
|-------------|---------|
| Shared policy module | `crates/lakehouse-engine/src/permission.rs`, beside `connection.rs`, takes `PermissionSettings`, `PolicySource`, `PolicyFields`, `UserMapping`, and the mapping errors from `adapter/permission.rs`, with their unit tests. One function reads the policy from the CONNECTION name and payload. A mapping error says whether it refuses a query or an export. The adapter keeps the gate over virtual tables, the admissions, the row filters, and the catalog-kind check. The export imports nothing from `adapter/` |
| Order of the export's CONNECTION checks | JSON object, field names, permission fields, credential fields, the `/catalog` address check of `LAKEKEEPER`, the `OPA_TRINO` refusal, plain HTTP, then the user mapping. All run before AWS STS and any catalog request, in the export call and in each writer |
| Batch-check client | `lakekeeper_batch_check` in `lakehouse-catalog` takes checks of any operation: `table` and `generic-table` with `read_data`, `table` with `commit`, `namespace` with `create_table` or `create_namespace`, and `warehouse` with `create_namespace`. It keeps its URL rule, answer validation, redaction, and errors. The adapter's request stays byte-identical. The advice for `CannotInspectPermissions` names the checked objects, not only tables |
| Check in the export call | After the table lookup: `commit` when the table exists. Otherwise look up the namespace levels: `create_table` on the namespace when every level exists, else `create_namespace` on the deepest existing level, or on the warehouse when none exists. The check runs before the first namespace creation |
| Check in the writer | `commit` on the table in append mode, and `create_table` on the namespace in both create modes, before the writer opens, creates, or stages the table. The check runs on the writer's one catalog session, before `TableWriteSession` takes it or through an accessor on it |
| Signed writer spec | Under the check, the export call adds a signature to the writer spec: HMAC-SHA256 over the exporting user and every other field of the spec, unambiguously encoded, under a key derived by HKDF-SHA256 from the CONNECTION password with a label of its own, so it never equals the sealed-storage key. `hkdf`, its re-exported `hmac`, and `sha2` are already dependencies of the engine crate. The writer verifies the signature in constant time after it has read the CONNECTION and mapped the user, before AWS STS and any catalog request. The writer reads whether the check is on from the CONNECTION, never from the spec. The signature code is one module of the export |
| `docs/security.md` | Export grants, Who can bypass the export script, and What the check does not enforce state the export's check. A table lists each export step with its Lakekeeper action and grant. State that an export that may create a namespace needs `manage_grants` on the warehouse, not only on a namespace; that users who append need `modify`; that a denial tells an export role holder whether a table exists; that a direct call needs a writer spec the export signed; and the replay limit of direction D7 |
| `docs/export.md`, `docs/catalogs.md` | § The CONNECTION drops the "sets no `permission_check`" rule and links to the check. The two field rows of `catalogs.md` cover the export. Add the check to § How an export runs |
| `specs/mission.md` | The Access control bullet of Core Capability 8 names the export |

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Code | `crates/lakehouse-engine/src/export/target.rs`, the `CHECK_FIELD` refusal in `read_connection` | Replaced by the shared policy parsing |
| Test cases | `crates/lakehouse-e2e/tests/e2e_local/export.rs`, `export_refuses_unwritable_connections_and_column_names`: the `permission_check` and `permission_check, SINGLE_COMMIT` cases and the scenario line of the removed scenario | The refusal no longer exists. The `OPA_TRINO` and OPA-fields-alone cases move to the new scenarios' tests |

## Adjacent Code

| Decision | Location | Reason |
|----------|----------|--------|
| Refactor | `crates/lakehouse-engine/src/adapter/permission.rs` → `crates/lakehouse-engine/src/permission.rs` | The export needs the same policy parsing and user mapping, and a copy is the defect the issue reports. Covered by `permission_tests.rs`, whose assertions stay unchanged |
| Generalize | `crates/lakehouse-catalog/src/lakekeeper.rs`, `lakekeeper_batch_check` | It builds only `read_data` table checks. A second client would duplicate the URL rule, answer validation, and redaction. Covered by `lakekeeper_tests.rs`, including `the_request_equals_the_one_recorded_from_lakekeeper` |
| Generalize | `crates/lakehouse-catalog-write/src/iceberg_write.rs`, `ensure_namespace` | The check needs the deepest existing namespace level before anything is created. Split the lookup from the creation instead of adding a second walk. Covered by the E2E test `export_creates_missing_namespace_and_table` |
| Generalize | `crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs`, `Scope` and `set_user_assignments` | Grants reach only a fixed list of fixture namespaces and tables. The new tests grant on namespaces and tables they create, nested ones included, whose names the ID lookups do not encode today. `ensure_namespace` in `common/lakekeeper_generic.rs` creates them |

Follow-ups: none.

## Verification

### Scenario Coverage

E2E tests of `e2e_lakekeeper/export_permission.rs` run in the `e2e_lakekeeper_test` binary, whose stack has OpenFGA.

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| An export into an existing table needs commit on that table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_append_needs_commit` |
| An export into a new table needs create_table on its namespace | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_new_table_needs_create_table` |
| An export that creates a namespace needs create_namespace on the nearest existing parent | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_new_namespace_needs_create_namespace_on_the_nearest_parent` |
| A refused export writes nothing and names the user, the target, and the missing action | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refusal_writes_nothing` |
| A direct call with a writer spec that no export generated is refused | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_a_handwritten_writer_spec` |
| Every writer asks Lakekeeper before it opens the table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_a_writer_after_the_grant_is_revoked` |
| A user that user_mapping cannot map is refused before any request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_an_unmappable_user_before_role_assumption` |
| A check that Lakekeeper does not answer refuses the export | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_when_the_connection_cannot_inspect_permissions` |
| The export refuses the permission fields that the adapter refuses | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_the_permission_fields_the_adapter_refuses` |
| An export through an OPA_TRINO CONNECTION is refused | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_an_opa_checked_connection` |

- `export_permission_refuses_a_handwritten_writer_spec` asserts the signature refusal's own text, so a malformed spec cannot pass as a refusal. One case carries the `lakehouse.export-id` that the catalog shows for an existing table.
- `export_permission_refuses_a_writer_after_the_grant_is_revoked` exports into a missing child namespace from a source whose first row a Lua script delays. The child namespace appears only after the export call passed its check, so the test waits for it in the catalog, revokes the `create` grant on the parent, and expects the writer's refusal for `create_table` and no table. It then repeats the `EXPORT` and expects a refusal before reading.
- `export_permission_refusal_writes_nothing` includes a source view that a user with the grant owns.
- `export_refuses_the_permission_fields_the_adapter_refuses` runs `CREATE VIRTUAL SCHEMA` and the export for each payload and expects the same reason in both errors.
- The unreachable, non-2xx, and unreadable answers of the batch-check stay proved by the fault-injection tests in `crates/lakehouse-catalog/src/lakekeeper_tests.rs`.
- Unit tests: one request-shape test per new operation against its recorded fixture, the choice of the checked object from the existing namespace levels, and the signature: a signed spec verifies, and a change of any field, of the user, or of the password does not. The fixture set `crates/lakehouse-catalog/tests/fixtures/lakekeeper/batch-check/` gains `commit.json`, `create-table.json`, `create-namespace.json`, and `create-namespace-in-warehouse.json`, recorded by `LH_LAKEKEEPER_FIXTURE_CAPTURE=1 make test-e2e-lakekeeper E2E_TEST_ARGS='authz_batch_check_fixtures'` and compared by `authz_batch_check_fixtures_match_live_contract`. Its `README.md` states the new operations.

### Manual Testing

Run against the Lakekeeper stack (`make lakekeeper-up test-e2e-lakekeeper E2E_TEST_ARGS='export_permission'` provisions the users, the grants, and the CONNECTION). `<profile>` is an `exapump` profile of the named Exasol user.

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| export-permission-check | As a user whose principal holds `create` on namespace `demo`: `exapump sql -p <profile> "EXPORT (SELECT 1 AS ID) INTO SCRIPT LHVS.LAKEHOUSE_EXPORT WITH CATALOG_CONNECTION = '<checked connection>' TABLE_NAME = 'demo.t' ALLOW_HTTP = 'true'"`, twice | The first run reports 1 row. The second fails, naming the user, the principal, the action `commit`, and `demo.t` |
| export-catalog-storage | The same statement as a user without any grant, with `TABLE_NAME = 'demo.t2'` | Fails, naming the action `create_table` and `demo`. The text `does not apply the permission check` is gone, and the catalog holds no `demo.t2` |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Unit tests | `cargo test --workspace --lib` | 0 failures |
| E2E, Lakekeeper, new tests | `make lakekeeper-up test-e2e-lakekeeper E2E_TEST_ARGS='export_permission'` | 0 failures |
| E2E, Lakekeeper, affected exports | `make test-e2e-lakekeeper E2E_TEST_ARGS='export_write'` | 0 failures |
| E2E, Lakekeeper, adapter check | `make test-e2e-lakekeeper E2E_TEST_ARGS='permission_check'` | 0 failures |
| E2E, Lakekeeper, fixtures | `make test-e2e-lakekeeper E2E_TEST_ARGS='authz_batch_check_fixtures'` | 0 failures |
| E2E, local, exports | `make e2e-up test-e2e E2E_TEST_ARGS='export::'` | 0 failures |
| Lint and format | `make fmt-check lint` | Exit 0 |
