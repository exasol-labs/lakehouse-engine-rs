# Code Review Findings: add-opa-trino-permission-check

## Summary
- Files reviewed: 33
- Total findings: 4

The review read the code and ran no test, build, or lint. The production code has no finding.

## Findings

### crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs

#### [UNTESTED_BEHAVIOR] No test proves that a configured `opa_trino_catalog` reaches OPA
- Location: line 227 (the scenario "The adapter sends Trino's authorization input for reading a table")
- Issue: The scenario requires the adapter to send the Trino catalog name exactly as configured. Every OPA test leaves `opa_trino_catalog` absent, so each one exercises only the default to `warehouse`. The only tests that set the field are the type-error row in `credential_exposure.rs` and the unchecked CONNECTION in `opa_fixture.rs`. The unit tests in `opa_tests.rs` pass the catalog straight into `OpaReadCheck`. If `PermissionSettings::parse` dropped the field, or `authorize` always used `creds.warehouse`, every test would still pass. `docs/security.md` states that a wrong catalog name can allow every table, so the field decides access.
- Fix: In `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`, add the test `opa_check_sends_the_configured_trino_catalog_name` with the line `/// Scenario: The adapter sends Trino's authorization input for reading a table`. In it, call `opa_setup()`, then `swap_connection(&checked_password(OPA_POLICY_URI_INTERNAL).with_field("opa_trino_catalog", "Lake_Prod"))`. Then call `assert_refused(READER, &select(&["id"], VS_SWAPPED, OPA_ALLOWED), &[OPA_ALLOWED])`, and assert that the returned message contains `denies AccessCatalog` and `the Trino catalog 'Lake_Prod'`. `READER` holds a grant on `opa.allowed`, and the bridge denies a catalog it does not manage, so only the configured name can cause the refusal. Add the test to the Scenario Coverage table of `specs/_plans/add-opa-trino-permission-check/plan.md`.

#### [DUPLICATED_TEST_SETUP] The Exasol user setup is a second copy in the same test binary
- Location: lines 89-93
- Issue: `opa_setup` repeats the `DROP USER IF EXISTS ... CASCADE`, `CREATE USER ... IDENTIFIED BY`, and `GRANT CREATE SESSION` statements that `permission_setup` in `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` runs over the same `ExasolUser` type. `specs/testing.md` § Test code requires the change that writes the second copy of a setup block to extract it.
- Fix: In `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs`, add `fn recreate_users(sys: &mut ExaConn, users: &[ExasolUser])` next to `connect_as`, running those three statements for each user. In `permission_setup`, replace the `DROP USER` loop with `recreate_users(&mut sys, &PERMISSION_USERS)` and delete the later `CREATE USER` loop. In `opa.rs`, import `recreate_users` from `super` and replace the loop at lines 89-93 with `recreate_users(&mut sys, &USERS)`.

### crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs

#### [POSITION_COUPLED_TEST] The OPA row asserts a CONNECTION name built from its position in the table
- Location: line 1846
- Issue: The row expects `CONNECTION 'DIRECT_STORAGE_BAD_CREDS_5'`, and the loop builds that name from `enumerate()`. Adding, removing, or reordering an earlier row fails this row without any change in behavior.
- Fix: In `malformed_connections_are_rejected_at_create_virtual_schema`, build the name as `let conn_name = format!("{label}_CREDS");`, remove `.enumerate()` and the `index` binding from the loop, and change the expected text of the `REJECTS_OPA_POLICY` row to `CONNECTION 'REJECTS_OPA_POLICY_CREDS'`.

### crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs

#### [STALE_DESCRIPTION] The Keycloak client description of `lakehouse-reader-b` no longer matches its grants
- Location: line 631
- Issue: `provision_authz_fixture` now also grants `READER_B` `select` on the namespace `opa`. The description of that client in `scripts/keycloak-realm-iceberg.json`, line 713, still says that it "holds a grant on authz_beta only".
- Fix: In `scripts/keycloak-realm-iceberg.json`, in the `description` of the client `lakehouse-reader-b`, replace `(holds a grant on authz_beta only)` with `(holds a select grant on authz_beta and on the namespace opa, and manages no grant)`.
