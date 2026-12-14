# Code Review Findings: change-permission-check-connection-policy

## Summary
- Files reviewed: 30
- Total findings: 4

Evidence gathered during review: `cargo test --workspace --lib` exit 0 (all suites pass), `cargo check --workspace --tests` with every `lakehouse-e2e` feature exit 0, `make fmt-check lint` exit 0. The no-trace grep outside `specs/` returns no match. The E2E suites were not run.

## Findings

### crates/lakehouse-engine/src/adapter/mod.rs

#### [UNTESTED_WIRING] The CONNECTION policy never reaches the kind and URI checks in any test
- Location: `read_catalog_connection`, the `require_supported_kind` and `require_management_url` calls
- Issue: The policy now comes from the CONNECTION payload, and `read_catalog_connection` is the only place that applies the two checks to it. `permission_tests.rs` calls `PermissionSettings::require_supported_kind` and `require_management_url` directly, and no unit or E2E test drives a payload with `permission_check` through `read_catalog_connection` (`grep -rn "requires the Iceberg REST" crates/lakehouse-e2e/tests` and a search of `adapter_tests.rs` for `permission_check` both return nothing). Deleting either call from `read_catalog_connection` passes every test, and the scenario "The check is accepted only for an Iceberg REST catalog URI that ends in /catalog" would then fail silently.
- Fix: In `crates/lakehouse-engine/src/adapter/adapter_tests.rs`, add two tests that call `resolve_config_over`, each tagged `/// Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog`. (a) Props `{"CATALOG_CONNECTION": "MY_CONN", "CATALOG_KIND": "UNITY_CATALOG"}`, a password that a Unity Catalog CONNECTION accepts plus `"permission_check": "LAKEKEEPER", "user_mapping": "oidc~{{ user }}"`: assert the error equals `permission_check = 'LAKEKEEPER' requires the Iceberg REST catalog kind`. (b) Props `{"CATALOG_CONNECTION": "MY_CONN"}`, address `http://catalog.example.com/api`, the same policy fields on an Iceberg REST password: assert the error names the URI and `/catalog`.

### crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs

#### [TEST_STATE_LEAK] The alter-only test leaves a grant and a property behind for later tests
- Location: `permission_check_lists_unreadable_tables_and_refuses_their_queries`
- Issue: The test runs `GRANT ALTER ON LK_PERM_LAKEHOUSE TO LK_PERM_DENIED` and never revokes it. It resets `PARALLELISM_FACTOR` only as its last statement, so a failed assertion before that line leaves `PARALLELISM_FACTOR = '2'` on the shared `VS_PERMISSION`. `permission_setup` runs once per process (`OnceLock`) and the suite runs with `--test-threads=1`, so every test that runs later in the same process sees the extra privilege and, after a failure, the changed property. Their outcome then depends on test order (code-guardrails: tests are repeatable, no shared mutable state).
- Fix: Right after the `GRANT ALTER` statement, create a local guard value whose `Drop` runs, as SYS through `exa_conn()`, `ALTER VIRTUAL SCHEMA {VS_PERMISSION} SET PARALLELISM_FACTOR = null` and `REVOKE ALTER ON {VS_PERMISSION} FROM {DENIED_USER.0}`. Delete the trailing `sys.execute(... SET PARALLELISM_FACTOR = null ...)` statement.

### docs/security.md

#### [DOC_NARROWS_PLANNED_TRADE_OFF] The "Another CONNECTION" limit is narrower than the plan states it
- Location: § What the check enforces, bullet "Another CONNECTION"
- Issue: The doc says the check holds only if the owner holds `ACCESS` on no CONNECTION "to the same catalog" without `permission_check`. The plan's Impact states the trade-off as "Enforcement holds only if the virtual schema's owner has `ACCESS` on no CONNECTION without a policy", with no restriction to the same catalog. A user with `ALTER` on the virtual schema can also change `CATALOG_KIND` together with `CATALOG_CONNECTION`, so the qualifier tells an operator that a CONNECTION to another catalog or to raw storage is safe to grant, which the plan does not claim.
- Fix: In `docs/security.md`, in the "Another CONNECTION" bullet, replace "holds `ACCESS` on no CONNECTION to the same catalog without `permission_check`" with "holds `ACCESS` on no CONNECTION without `permission_check`".

### crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs, crates/lakehouse-e2e/tests/e2e_local/export.rs, crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs, crates/lakehouse-engine/src/adapter/permission_tests.rs

#### [PLAN_TEST_NAME_DRIFT] Five planned test names do not exist
- Location: plan.md § Verification, Scenario Coverage table
- Issue: The scenarios are tagged on other tests than the plan names, so a verification run that looks up the planned names finds none of them (`grep -rn` for each name in `crates/` returns no match):
  - `an_absent_or_empty_permission_check_is_off_and_compiles_nothing` is `an_absent_permission_check_is_off_and_compiles_nothing` in `permission_tests.rs`.
  - `invalid_permission_fields_refuse_create_refresh_set_and_query` and `an_unknown_connection_field_refuses_create_query_and_export` (planned in a new `connection_validation.rs`) are rows of `alter_connection_rotates_the_secret_and_keeps_the_grants` in `credential_exposure.rs` (query and refresh) and of `export_refuses_unwritable_connections_and_column_names` in `export.rs` (create and export). Create and setProperties share `handle_create_virtual_schema` with refresh (`dispatch`), so the refresh row exercises their path.
  - `export_refuses_a_connection_that_sets_permission_check` is a row of `export_refuses_unwritable_connections_and_column_names`.
  - `permission_check_survives_a_user_who_can_alter_only_the_virtual_schema` is folded into `permission_check_lists_unreadable_tables_and_refuses_their_queries`.
  - `permission_check_refuses_an_unmappable_user_before_role_assumption` exists, but maps `SYS` to an empty principal instead of the planned delimited user `ALICE SMITH`. The mapping error being returned at all proves it ran before role assumption, because the closed STS port would otherwise fail first.
- Fix: In `specs/_plans/change-permission-check-connection-policy/plan.md` § Scenario Coverage, replace each planned test location and name above with the actual file and test name listed, change the `connection_validation.rs` rows to `credential_exposure.rs::alter_connection_rotates_the_secret_and_keeps_the_grants` and `export.rs::export_refuses_unwritable_connections_and_column_names`, and change the unmappable-user row's description to "the CONNECTION is replaced by a payload that names an unassumable role; `SYS`, which the template maps to an empty principal, queries it, and the test asserts the mapping refusal".
