# Plan: add-export-lakekeeper-permission-check

## Summary

`EXPORT ... INTO SCRIPT` applies the Lakekeeper permission check of a CONNECTION that sets `permission_check = 'LAKEKEEPER'` (#754). It asks Lakekeeper before it reads any row, each writer asks again, and a writer accepts only a writer spec that the export signed for the same user.

## Context

- The export refuses every CONNECTION that sets `permission_check`, so a site that uses the check needs a second CONNECTION without a policy to export. A user with `ALTER` on the virtual schema can point it at that CONNECTION and read every table.
- The export ignores the policy fields when `permission_check` is absent, so it accepts payloads the adapter refuses, such as `"user_mapping": 42`.
- The statement's first call creates missing namespaces before any writer runs, so the question to Lakekeeper falls between its lookups and its first creation.
- A holder of the export role can call `LAKEHOUSE_EXPORT` in a `SELECT` with a made-up writer spec. A create-mode writer appends to any table whose `lakehouse.export-id` equals the spec's `export_id`, because the parallel writers of one export share the table.
- The CONNECTION's identity owns what the export creates. The exporting user's principal holds no `commit` on a table that the other writers of its export created, so a create-mode writer cannot ask for `commit`.
- The E2E stack runs Lakekeeper v0.15.3. Its published authorization model grants table `commit` through `write` or `modify`, and namespace and warehouse creation rights through `create`. The issue's table was verified against v0.13.1.
- Component, data flow, interface, and dependency changes: `architecture.md` in this directory.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| Export Permission Check | NEW | `access-control/export-permission-check/spec.md` |
| EXPORT INTO SCRIPT Catalog and Storage Access | CHANGED | `export/export-catalog-storage/spec.md` |

## Impact

- An export through a CONNECTION with `permission_check = 'LAKEKEEPER'` runs when the exporting user's mapped principal holds the right on the target. Today it is refused.
- **Breaking:** the export refuses a CONNECTION whose `permission_check`, `user_mapping`, `opa_policy_uri`, `opa_row_filters_uri`, or `opa_trino_catalog` is not a JSON string, also without `permission_check`. `CREATE VIRTUAL SCHEMA` already refuses such a CONNECTION.
- Operators grant the CONNECTION's identity `manage_grants` on every namespace that users export into, or on the warehouse. An export that may create a top-level namespace needs it on the warehouse.
- Operators grant exporting users `create` on the namespace to create tables, `create` on the warehouse to create top-level namespaces, and `write` or `modify` to append. A user who creates a table by export needs a further grant to append to it or read it.
- With the check on, a direct `SELECT LAKEHOUSE_EXPORT(...)` with a self-made writer spec stops working.
- An export through a CONNECTION with `permission_check = 'OPA_TRINO'` stays refused, with a new error text.
- An export through a CONNECTION without `permission_check` is unchanged, apart from the type check above.

## Requirements

| Requirement | Details |
|-------------|---------|
| One reader of the policy fields | `crates/lakehouse-engine/src/permission.rs` takes `PolicyFields`, `PolicySource`, `PermissionSettings`, and `UserMapping` out of `adapter/permission.rs`. It reads the five fields from the payload and adds the `CONNECTION '<name>'` prefix, so the adapter and the export cannot differ. The catalog-kind rule, `PermissionCheck`, `PermissionGate`, admissions, and row filters stay in the adapter |
| Adapter behavior unchanged | No adapter error text, request, or SQL changes. Existing adapter tests keep their assertions |
| Order in the export's CONNECTION read | JSON object, field names, policy fields, refusal of `OPA_TRINO`, credential checks, `/catalog` URI, plain HTTP, user mapping. All of it runs before the first request, in the statement's first call and in each writer, through the one existing CONNECTION reader |
| Current user, first step | Observe on a live Exasol that the statement's first call and the writers of the generated SELECT report the same current user (intent D12). An absent user is refused, never exported unchecked |
| Lakekeeper request | `lakehouse-catalog` gains one function beside `lakekeeper_batch_check` that asks about one export target: `commit` on a table, `create_table` on a namespace, or `create_namespace` on a namespace or the warehouse. It shares the request, answer, and refusal code. A 403 `CannotInspectPermissions` names the object that needs the grant |
| Namespace lookup | `TableWriteSession` exposes the first missing level of a namespace. The export asks Lakekeeper between that lookup and `ensure_namespace`. With the check off, the catalog requests stay as they are |
| Writer's question | `commit` in append mode, `create_table` in both create modes, before the writer creates, stages, or loads the table |
| Signature | HKDF-SHA256, which the engine already uses, under the CONNECTION password with an info label of its own, over the user and the spec's canonical text without the signature, with each part length-prefixed. The comparison does not exit early. The writer verifies before any request. With the check off, the spec has no `signature` member, and the writer ignores one it finds |
| Documentation | `docs/export.md`: the CONNECTION requirements, the export role, and which grants each export needs. `docs/security.md`: Export grants, Who can bypass the export script (with the limits of intent D3, D9, and D10), Lakekeeper permission check setup (`manage_grants` on the warehouse for an export that may create a top-level namespace), and the Exports bullet of What the check does not enforce. `docs/catalogs.md`: the `permission_check` and `user_mapping` rows and the Lakekeeper paragraph. `specs/mission.md`: the Access control bullet of Core Capability 8. `crates/lakehouse-catalog/tests/fixtures/lakekeeper/batch-check/README.md`: the new fixtures |

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Branch | `crates/lakehouse-engine/src/export/target.rs`, the `CHECK_FIELD` refusal in `read_connection` | Replaced by the shared policy reader and the `OPA_TRINO` refusal |
| Function | `crates/lakehouse-engine/src/adapter/connection.rs`, the inline `PolicyFields` construction in `read_connection` | Moves into `permission.rs` |
| Test cases | `crates/lakehouse-e2e/tests/e2e_local/export.rs`, the two `EXPORT_E2E_PERMISSION_CREDS` rows, the `EXPORT_E2E_OPA_CREDS` row, and the `/// Scenario: A CONNECTION that sets permission_check is refused before any data is read` line of `export_refuses_unwritable_connections_and_column_names` | Test the removed scenario |
| Docs | `docs/export.md`, the bullet "The CONNECTION sets no `permission_check`"; `docs/security.md`, the sentence that neither check applies to exports | False after the change |

## Verification

### Scenario Coverage

The Lakekeeper E2E tests live in a new module, `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs`. Each test has its own Exasol user and target namespace, and grants through the `AuthzFixture` helpers, which gain a grant on a namespace or table created at run time.

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| An export asks Lakekeeper for the one right its target needs | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_succeeds_with_exactly_the_right_its_target_needs` |
| A denied export writes nothing and names the missing right | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_without_the_right_writes_nothing_and_names_it` |
| A table that an export creates gives the exporting user no right on it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_into_its_own_new_table_needs_a_commit_grant` |
| A right revoked after the statement started refuses the writers | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_writers_refuse_a_right_revoked_after_the_start` |
| A direct call of the writer cannot skip the check | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_writer_refuses_a_spec_no_export_signed` |
| A writer spec's signature covers the user, the CONNECTION, and every field | Unit | `crates/lakehouse-engine/src/export/export_tests.rs` | `a_signature_holds_only_for_its_user_password_and_unchanged_spec` |
| A failed check refuses the export and names the cause | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_refuses_when_the_connection_cannot_inspect_the_target` |
| manage_grants on a namespace is enough for exports into it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_needs_grant_inspection_only_on_the_target_namespace` |
| The export refuses the permission fields that the virtual schema refuses | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_and_virtual_schema_refuse_the_same_permission_fields` |
| An exporting user that user_mapping cannot map is refused before any request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_refuses_an_unmappable_user_before_role_assumption` |
| A CONNECTION with permission_check OPA_TRINO is refused | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_an_opa_connection_before_reading` |

- The revocation test uses a source over a Lua script that waits before its first row, polls the catalog until the export has created the namespace, and then revokes the right.
- The direct-call test reads the target's `lakehouse.export-id` from the catalog and checks the table's snapshots before and after.
- `export_and_virtual_schema_refuse_the_same_permission_fields` compares each export error with the `CREATE VIRTUAL SCHEMA` error for the same payload.

Supporting tests:

- Unit, `crates/lakehouse-catalog/src/lakekeeper_tests.rs`: the request for each export target equals its recorded fixture, and an unreadable answer is an error. The new fixtures `commit.json`, `create-table.json`, `create-namespace.json`, and `create-child-namespace.json` are captured from the live stack, and `authz_batch_check_fixtures_match_live_contract` compares them.
- Unit, `crates/lakehouse-engine/src/permission_tests.rs`: the settings and mapping tests of `adapter/permission_tests.rs`, moved with their names and assertions.
- Unit, `crates/lakehouse-engine/src/export/export_tests.rs`: the writer spec carries no signature when the check is off.

### Manual Testing

Run against the Lakekeeper stack (`make lakekeeper-up`), as an exporting user `ALICE` whom `user_mapping` maps to `oidc~alice@lakehouse.test`. `CHECKED_CREDS` sets `permission_check = 'LAKEKEEPER'`. `ALICE_DSN` holds the user's DSN with `validateservercertificate=0`.

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| Export Permission Check | `exapump sql --dsn "$ALICE_DSN" "EXPORT (SELECT 1 AS ID) INTO SCRIPT LHVS.LAKEHOUSE_EXPORT WITH CATALOG_CONNECTION = 'CHECKED_CREDS' TABLE_NAME = 'manual.t' ALLOW_HTTP = 'true'"` without a grant, then again after granting `create` on the namespace `manual` | First an error naming `ALICE`, `oidc~alice@lakehouse.test`, `manual`, and `create_table`, then row count 1 |
| EXPORT INTO SCRIPT Catalog and Storage Access | The same statement through a CONNECTION with `permission_check` set to `OPA_TRINO` | An error naming the CONNECTION and stating that the export applies only the `LAKEKEEPER` permission check |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Unit tests | `cargo test --workspace` | 0 failures |
| Fixture capture | `LH_LAKEKEEPER_FIXTURE_CAPTURE=1 make test-e2e-lakekeeper E2E_TEST_ARGS='authz_batch_check_fixtures_match_live_contract'` | Four new fixture files, no change on a second run |
| Affected Lakekeeper E2E | `make lakekeeper-up`, then `make test-e2e-lakekeeper` once per filter: `E2E_TEST_ARGS='export_permission::'`, `E2E_TEST_ARGS='export_write::'`, `E2E_TEST_ARGS='permission_check_'`, `E2E_TEST_ARGS='authz_'` | 0 failures |
| Affected OPA E2E | `make test-e2e-lakekeeper E2E_TEST_ARGS='opa::'` | 0 failures |
| Affected local E2E | `make e2e-up`, then `make test-e2e` once per filter: `E2E_TEST_ARGS='export::'`, `E2E_TEST_ARGS='export_append::'`, `E2E_TEST_ARGS='export_partition::'`, `E2E_TEST_ARGS='credential_exposure::'` | 0 failures |
| Lint and format | `make fmt-check lint` | 0 errors, no changes |
