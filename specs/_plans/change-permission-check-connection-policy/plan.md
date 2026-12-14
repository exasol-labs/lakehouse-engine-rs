# Plan: change-permission-check-connection-policy

## Summary

The Lakekeeper permission policy is read from the CONNECTION payload fields `permission_check` and `user_mapping`, and every CONNECTION reader that validates refuses a payload field it does not know (#747). A user who can alter a virtual schema but not its CONNECTION cannot switch the check off, and a misspelled policy field fails the request.

**No trace.** Once implemented, the repository reads as if `PERMISSION_CHECK` and `USER_MAPPING` had never been virtual-schema properties. See § Requirements.

## Context

- A user holding only `ALTER` on a virtual schema can set every virtual-schema property, while the same user's `ALTER CONNECTION` fails with `insufficient privileges for altering connection` (#747).
- The export and the planned import have no virtual schema. The CONNECTION is the only object they share with a virtual schema that an exporting user cannot change.
- The CONNECTION parse ignores unknown fields today: a payload with misspelled policy fields was accepted, and a user without a Lakekeeper grant read every row through it.
- One parse, `parse_creds` in `crates/lakehouse-engine/src/connection.rs`, serves the adapter and the export. The scan UDF reads only the nine storage fields and validates nothing.
- The architecture delta (`architecture.md` in this plan) makes the CONNECTION field names a closed set and moves the Lakekeeper dependency's trigger to the payload.
- The OPA permission mode (#TBD) builds on this change. Permission checks for export writes, import, and a policy-only CONNECTION are out of scope.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| vs-adapter/lakekeeper-permission-check | CHANGED | `vs-adapter/lakekeeper-permission-check/spec.md` |
| connection/connection-credentials | CHANGED | `connection/connection-credentials/spec.md` |
| export/export-catalog-storage | CHANGED | `export/export-catalog-storage/spec.md` |
| vs-properties/property-name-validation | CHANGED | `vs-properties/property-name-validation/spec.md` |
| vs-properties/property-value-validation | CHANGED | `vs-properties/property-value-validation/spec.md` |
| catalog/catalog-http-resilience | CHANGED | `catalog/catalog-http-resilience/spec.md` |
| catalog/pushdown-catalog-session | CHANGED | `catalog/pushdown-catalog-session/spec.md` |
| file-planning/pushdown-format-neutral-resolution | CHANGED | `file-planning/pushdown-format-neutral-resolution/spec.md` |

## Impact

Breaking changes:

- **A CONNECTION payload with an unknown field is refused** on every createVirtualSchema, refresh, setProperties, and pushdown request through it and by the export, under every catalog kind.
- **An export through a CONNECTION that sets `permission_check` is refused**, until permission checks for export writes ship.

Documented trade-offs (`docs/security.md`):

- `ALTER CONNECTION` replaces the whole payload, so editing `user_mapping` means resending every secret, and every secret rotation rewrites the policy.
- Exasol does not validate the payload when it stores it, so a broken policy edit fails at the next statement, not at `ALTER CONNECTION`.
- A user with `ALTER` on the virtual schema can point `CATALOG_CONNECTION` at another CONNECTION. Enforcement holds only if the virtual schema's owner has `ACCESS` on no CONNECTION without a policy.

## Requirements

| Requirement | Details |
|-------------|---------|
| No trace | After implementation, nothing in the repository names `PERMISSION_CHECK` or `USER_MAPPING` as a virtual-schema property, or names the misspelling `PERMISSION_CHEK`: no code, constant, comment, error message, test, test name, test fixture, fixture README, doc, spec, `specs/mission.md`, `specs/architecture.md`, commit message, PR title, or PR body. The only exception is this plan's own files once `/speq:record` archives them. |
| No narration | No artifact says the policy "moved", "now" lives in the CONNECTION, was "formerly" a property, or is read "instead of" a property. Docs, specs, comments, and the PR describe the CONNECTION fields as the only way the policy has ever been configured. No doc gets a migration or upgrade note. |
| No special case | The old names get no handling of their own. Like any name the adapter never knew, they fall under the generic `unknown property` check of `vs-properties/property-name-validation`, and no test sets them to prove it. |

## Implementation Design

- `crates/lakehouse-engine/src/connection.rs` owns the closed list of payload field names. A new check there rejects unknown names in one error with did-you-mean suggestions, before `parse_creds` and every other field check. It reuses the edit-distance suggestion of `adapter/properties.rs`, moved to a shared helper that both callers use.
- The same module reads `permission_check` and `user_mapping` as raw strings into a small policy value returned beside `ConnectionCreds`, refusing a non-string value. `ConnectionCreds` gains no field.
- `adapter/connection.rs::read_connection` passes the raw policy to `PermissionSettings::parse` in `adapter/permission.rs` and returns the parsed settings on `Resolved`. `adapter/permission.rs` stops importing property names and names the CONNECTION in its errors.
- `adapter/mod.rs`: `resolve_connection_config` runs `require_supported_kind` and `require_management_url` on the settings from `Resolved`. The pushdown path keeps the settings in the statement state and builds each request's `PermissionCheck` from them. On the first pushdown of a statement the user is mapped before `resolve_aws_identity` and before any catalog request.
- `adapter/properties.rs`: remove `PERMISSION_CHECK` and `USER_MAPPING` from `PROPERTY_NAMES` and `VsProperties`.
- `export/target.rs::read_connection`: the export runs the shared name check and refuses a non-empty `permission_check` with a named error.
- Docs: `docs/security.md` moves the setup to the CONNECTION payload, with a CONNECTION example whose multi-line `user_mapping` is escaped inside the JSON, and documents the three trade-offs of Impact. `docs/catalogs.md` lists `permission_check` and `user_mapping` among the CONNECTION fields and states that an unknown field is refused. `docs/tuning.md` drops the two property rows. `docs/export.md` states that the export refuses a CONNECTION that sets `permission_check`.

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Constants | `crates/lakehouse-engine/src/adapter/properties.rs` `PERMISSION_CHECK`, `USER_MAPPING` | The properties are removed |
| Field | `crates/lakehouse-engine/src/adapter/properties.rs` `VsProperties::permission` | The settings come from the CONNECTION |
| Test entries | `crates/lakehouse-engine/src/adapter/properties_tests.rs` lines naming `PERMISSION_CHECK`, `USER_MAPPING`, `PERMISSION_CHEK` | The properties are removed |
| Test entries | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` `PERMISSION_CHEK` suggestion and `USER_MAPPING` known-name entry | The properties are removed |
| Test setup | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` `permission_setup` and `create_proxy_virtual_schema` `.with_property(...)` calls for the two names, and the `EXA_ALL_VIRTUAL_SCHEMA_PROPERTIES` assertion in `permission_check_grants_decide_each_mapped_users_query` | The policy is set in `CatalogConnectionPassword`; `uninspecting_password()` and the proxied CONNECTION payload carry `permission_check` and `user_mapping` too, or their virtual schemas run unchecked |
| Comments | `crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs` (lines 2 and 29), `crates/lakehouse-catalog/tests/fixtures/lakekeeper/batch-check/README.md` (line 84) | They name the properties |
| Error text | `crates/lakehouse-engine/src/adapter/permission.rs` `REQUIRES_ICEBERG_REST` and the denial's "mapped by 'USER_MAPPING'"; the sample denial in `docs/security.md` (line 179) | They name the properties; the field names `permission_check` and `user_mapping` replace them |
| Import | `crates/lakehouse-engine/src/adapter/permission_tests.rs` `USER_MAPPING` import | The constant is removed |
| Docs | `docs/tuning.md` rows `PERMISSION_CHECK`, `USER_MAPPING`; `docs/security.md` `ALTER VIRTUAL SCHEMA ... SET USER_MAPPING/PERMISSION_CHECK` steps and the "Changing the settings" bullet; `docs/catalogs.md` line 268 | The properties are removed |
| Mission | `specs/mission.md` Core Capability 8 "Access control" bullet | It names the removed property; reword to the CONNECTION payload |

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| A CONNECTION without permission_check leaves every request unchanged and contacts no management API | Unit | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `an_absent_permission_check_is_off_and_compiles_nothing` |
| Invalid permission fields are rejected before the catalog is contacted | Integration | `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `alter_connection_rotates_the_secret_and_keeps_the_grants` (query and refresh through each refused payload) |
| The check is accepted only for an Iceberg REST catalog URI that ends in /catalog | Integration | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs`, `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `malformed_connections_are_rejected_at_create_virtual_schema` (kind row), `alter_connection_rotates_the_secret_and_keeps_the_grants` (URI row) |
| user_mapping maps the querying user to a principal | Unit | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `a_template_maps_the_user_to_a_principal` |
| A user that user_mapping cannot map is refused before any request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` (the virtual schema is created through a working CONNECTION, then the CONNECTION is replaced by a payload that names an unassumable role; `SYS`, which the template maps to an empty principal, queries it, and the test asserts the mapping refusal) | `permission_check_refuses_an_unmappable_user_before_role_assumption` |
| A user that user_mapping cannot map is refused before any request | Unit | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `a_user_without_a_valid_principal_is_refused`, `an_absent_current_user_is_refused` (mapping logic) |
| The adapter trusts the template author and evaluates no user name as template text | Unit | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `a_user_name_is_data_and_never_template_text` |
| Grants on the mapped principal decide a live Exasol user's query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `permission_check_grants_decide_each_mapped_users_query` (policy in the CONNECTION payload) |
| A user who can alter the virtual schema but not its CONNECTION cannot switch the check off | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `permission_check_lists_unreadable_tables_and_refuses_their_queries` |
| A CONNECTION payload with an unknown field is refused | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs`, `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `export_refuses_unwritable_connections_and_column_names` (create and export), `alter_connection_rotates_the_secret_and_keeps_the_grants` (query and refresh) |
| Every field a CONNECTION reader reads is known under every catalog kind | Unit | `crates/lakehouse-engine/src/connection_tests.rs` | `every_field_a_reader_reads_is_known` |
| A CONNECTION that sets permission_check is refused before any data is read | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_unwritable_connections_and_column_names` (rows with and without `SINGLE_COMMIT`) |
| The error suggests the nearest known name for a close misspelling | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `create_suggests_the_nearest_known_property_name` (updated example) |
| Every property the adapter reads is known under every catalog kind | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `create_accepts_every_known_property_name` (21 names) |
| Pushdown and drop never validate properties | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `stray_persisted_properties_block_refresh_but_not_queries` (unchanged) |
| Every catalog request kind is bounded and retried | Unit | `crates/lakehouse-catalog/src/lakekeeper_tests.rs` | `a_batch_check_answered_503_once_succeeds_at_the_second_attempt` (unchanged) |
| The Lakekeeper permission check reuses the statement's one catalog session | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `a_statement_sends_one_token_request_and_one_batch_check_per_new_table` (policy in the CONNECTION payload) |
| Every pushdown request shape plans each table from its file list and its column notes | Integration | `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `unity_delta_join_and_aggregate_pushdown_return_correct_rows` (unchanged) |

Every other test that tags a `vs-adapter/lakekeeper-permission-check` scenario keeps its name and runs against `permission_setup`, which writes the policy into the CONNECTION payload.

### Manual Testing

Run against the local stack (`make e2e-up`) with `exapump sql`. `<payload>` is the stack's working CONNECTION payload.

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| connection/connection-credentials | `CREATE OR REPLACE CONNECTION C_TYPO TO '<catalog uri>' USER '' IDENTIFIED BY '{<payload>, "permision_check": "LAKEKEEPER"}';` then `CREATE VIRTUAL SCHEMA VS_TYPO USING <adapter> WITH CATALOG_CONNECTION = 'C_TYPO' NAMESPACE = '<ns>';` | Fails with `unknown field 'permision_check' (did you mean 'permission_check'?)` and no payload value |
| vs-adapter/lakekeeper-permission-check | On the Lakekeeper stack (`make lakekeeper-up`), `CREATE OR REPLACE CONNECTION` with `<payload>` plus `"permission_check": "LAKEKEEPER", "user_mapping": "{% if user is startingwith(\"LK_\") %}\n  oidc~{{ user[3:]\|lower }}@lakehouse.test\n{% endif %}"`, create a virtual schema over it, then `SELECT COUNT(*)` as a user with no Lakekeeper grant | The query fails with the denial naming the user, the mapped principal, and the table |
| vs-adapter/lakekeeper-permission-check | As a user with only `ALTER` and `SELECT` on that virtual schema: `ALTER CONNECTION <conn> TO '<uri>' IDENTIFIED BY '{}';`, then `ALTER VIRTUAL SCHEMA <vs> REFRESH;`, then the same `SELECT` | `insufficient privileges for altering connection`; the refresh succeeds; the `SELECT` is still denied |
| export/export-catalog-storage | `EXPORT (SELECT 1 AS A) INTO SCRIPT <schema>.LAKEHOUSE_EXPORT WITH CATALOG_CONNECTION = '<conn with permission_check>' TABLE_NAME = '<ns>.t_perm';` | Fails, naming the CONNECTION and `permission_check`; the table is not created |
| vs-properties/property-name-validation | `CREATE VIRTUAL SCHEMA VS_TZ USING <adapter> WITH CATALOG_CONNECTION = '<conn>' NAMESPACE = '<ns>' SESSION_TIME_ZON = 'UTC';` | Fails with `unknown property 'SESSION_TIME_ZON' (did you mean 'SESSION_TIME_ZONE'?)` |
| vs-properties/property-value-validation | (Background reference only; covered by the property-name row) | No behavior change |
| catalog/catalog-http-resilience, catalog/pushdown-catalog-session, file-planning/pushdown-format-neutral-resolution | `make test-e2e-lakekeeper` | The batch-check and session tests pass with the policy in the CONNECTION payload |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test (host) | `cargo test --workspace --lib` | 0 failures |
| Test (local E2E) | `make e2e-up test-e2e` | 0 failures |
| Test (Lakekeeper E2E) | `make lakekeeper-up test-e2e-lakekeeper` | 0 failures |
| Lint and format | `make fmt-check lint` | 0 errors or warnings, no changes |
| No trace (tree) | `git grep -n -E 'PERMISSION_CHECK\|USER_MAPPING\|PERMISSION_CHEK' -- ':!specs/_plans' ':!specs/_archive'` | No match |
| No trace (history and PR) | `git log main..HEAD --format=%B \| grep -n -E 'PERMISSION_CHECK\|USER_MAPPING'` and a read of the PR title and body | No match |
| No narration | `git grep -n -i -E 'formerly\|no longer\|moved to\|now (lives\|read)\|instead of the propert' -- docs specs ':!specs/_plans' ':!specs/_archive'` | No match about the permission policy |
