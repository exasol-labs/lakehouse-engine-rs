# Tasks: add-export-permission-check

## Shared policy module
- [x] 1. Move the policy parsing, the user mapping, and the mapping errors into `crates/lakehouse-engine/src/permission.rs`, with their unit tests; one function reads the policy from the CONNECTION name and payload; a mapping error names the refused statement
  - Reuse: moved from the adapter's `permission` module: `PermissionSettings`, `UserMapping`; test helpers `user_error`, `principal`

## Batch-check client
- [x] 2. Generalize `lakekeeper_batch_check` to checks of any operation, with the adapter's request unchanged, and one request-shape test per new operation against its recorded fixture
  - Reuse: refactors `lakekeeper_batch_check`; reuses `lakekeeper_management_url`
- [x] 3. Record `commit.json`, `create-table.json`, `create-namespace.json`, and `create-namespace-in-warehouse.json` from a live Lakekeeper, add them to the live contract test, and state the new operations in the fixture `README.md`
  - Reuse: extends the existing `FIXTURE_CASES` and `authz_batch_check_fixtures_match_live_contract`

## Namespace lookup
- [x] 4. Split `ensure_namespace` into the lookup of the missing levels and their creation
  - Reuse: splits `ensure_namespace`; reuses `create_namespace_level`

## Export
- [x] 5. Read the permission fields in the export's CONNECTION checks in the plan's order; refuse `OPA_TRINO`; map the exporting user; remove the `CHECK_FIELD` refusal
  - Reuse: reuses `PermissionSettings`, `lakekeeper_management_url`, `refuse_plain_http`
- [x] 6. Sign the writer spec under the check and verify it in the writer before any request
  - Reuse: uses the installed `hkdf` and `sha2`, as the sealed storage envelope does
- [x] 7. Ask Lakekeeper in the export call before the first namespace creation, and in each writer before it opens, creates, or stages the table
  - Reuse: reuses `lakekeeper_batch_check`, `TableWriteSession::table_exists`

## E2E
- [x] 8. Extend the grant helper to namespaces and tables a test creates, nested ones included
  - Reuse: extends `Scope` and `set_user_assignments`; `rest_namespace` replaces the inline encoding in `table_metadata`
- [x] 9. `e2e_lakekeeper/export_permission.rs`: the eight Lakekeeper scenarios
  - Reuse: reuses `ExportRoute`, `assert_refused_before_reading`, `FAILING_SOURCE`, `recreate_users`, `grant_only`, `ensure_namespace` of `lakekeeper_generic`
- [x] 10. `e2e_local/export.rs`: `export_refuses_the_permission_fields_the_adapter_refuses`, `export_refuses_an_opa_checked_connection`; remove the cases of the removed scenario
  - Reuse: `assert_refused_before_reading`, `try_create_virtual_schema_with_password`; `ExportRoute::writer_spec` and `call_writer` replace the inline writer call in `export_errors_carry_no_connection_password`

## Docs
- [x] 11. `docs/security.md`, `docs/export.md`, `docs/catalogs.md`, `specs/mission.md`

## Verification
- [x] 12. Checklist of `plan.md`: build, unit tests, affected E2E filters, lint and format; manual tests
