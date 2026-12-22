# Verification Report: add-export-permission-check

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | An export through a `LAKEKEEPER`-checked CONNECTION writes only where the exporting user's Lakekeeper grants allow it, in the export call and in every writer |
| Code review | 5 findings, 5 fixed |
| Reuse | Refactored: the adapter's policy parsing and user mapping (now shared with the export), `lakekeeper_batch_check`, `ensure_namespace`, the E2E grant helper `Scope`/`set_user_assignments`, `table_metadata`'s namespace encoding, the unassumable-role CONNECTION of two E2E tests. Reused: `lakekeeper_management_url`, `refuse_plain_http`, `create_namespace_level`, `ExportRoute`, `assert_refused_before_reading`, `failing_source`, `recreate_users`, `grant_only` |

| Check | Status |
|-------|--------|
| Build | ✓ |
| Tests | ✓ |
| Lint | ✓ |
| Format | ✓ |
| Scenario Coverage | ✓ |
| Manual Tests | ✓ |

## Test Evidence

### Coverage

| Type | Coverage % |
|------|------------|
| Unit | not measured |
| Integration | not measured |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit | 2229 | 2229 | 0 |
| Integration | 75 | 75 | 0 |

The integration tests are the E2E tests that the change affects, not the full suites.

Lakekeeper suite (`make test-e2e-lakekeeper` with the filters `export_permission`, `export_write`, `permission_check`, `authz`, `opa::`), 62 tests:

- `authz_batch_check_fixtures_match_live_contract`
- `authz_check_for_another_identity_is_forbidden_without_grant_management`
- `authz_denied_and_missing_tables_answer_identically`
- `authz_direct_login_principal_id_is_idp_prefix_and_token_subject`
- `authz_fixture_provisioning_removes_a_stale_grant_on_the_scanned_tables_namespace`
- `authz_fixture_provisioning_removes_a_stale_reader_grant`
- `authz_management_api_is_mounted_beside_catalog_path_on_local_topology`
- `authz_warehouse_manage_grants_allows_checking_another_identity`
- `common::lakekeeper_authz::tests::normalize_replaces_the_error_id_value_only`
- `common::lakekeeper_authz::tests::normalize_turns_live_ids_back_into_placeholders`
- `common::lakekeeper_authz::tests::reconciliation_covers_the_namespace_of_every_fixture_table`
- `export_permission::export_permission_append_needs_commit`
- `export_permission::export_permission_new_namespace_needs_create_namespace_on_the_nearest_parent`
- `export_permission::export_permission_new_table_needs_create_table`
- `export_permission::export_permission_refusal_writes_nothing`
- `export_permission::export_permission_refuses_a_handwritten_writer_spec`
- `export_permission::export_permission_refuses_a_writer_after_the_grant_is_revoked`
- `export_permission::export_permission_refuses_an_appending_writer_after_the_grant_is_revoked`
- `export_permission::export_permission_refuses_an_unmappable_user_before_role_assumption`
- `export_permission::export_permission_refuses_when_the_connection_cannot_inspect_permissions`
- `export_write::export_appends_into_a_table_an_export_created`
- `export_write::export_bad_catalog_connection_fails_before_reading`
- `export_write::export_concurrent_writers_commit_once_with_the_export_id`
- `export_write::export_creates_missing_namespace_and_table`
- `export_write::export_empty_source_creates_no_table`
- `export_write::export_refuses_unsupported_column_types`
- `export_write::export_round_trips_every_supported_type`
- `export_write::export_single_commit_creates_the_table_with_its_rows`
- `export_write::export_wrong_storage_secret_fails_at_the_writer`
- `generic_tables::permission_check_covers_generic_tables`
- `opa::a_later_pushdown_asks_opa_about_its_whole_column_set`
- `opa::a_row_filter_for_another_identity_refuses_the_query`
- `opa::a_row_filters_columns_join_the_select_from_columns_set`
- `opa::an_opa_checked_statement_asks_once_per_new_table`
- `opa::an_unreadable_row_filter_answer_refuses_the_query`
- `opa::an_unsupported_row_filter_refuses_the_query`
- `opa::opa_check_applies_a_lower_case_rule_to_a_mixed_case_table`
- `opa::opa_check_decides_every_query_shape`
- `opa::opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind`
- `opa::opa_check_decides_the_columns_a_query_reads`
- `opa::opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog`
- `opa::opa_check_refuses_an_unmappable_user_before_any_request`
- `opa::opa_check_refuses_without_a_boolean_decision`
- `opa::opa_check_sees_the_user_who_queries_a_view_not_its_owner`
- `opa::opa_check_sends_the_configured_trino_catalog_name`
- `opa::opa_fixture_tables_read_in_full_without_a_permission_check`
- `opa::opa_row_filters_are_asked_once_per_table_with_trinos_input`
- `opa::opa_row_filters_combine_with_and_and_an_empty_list_filters_nothing`
- `opa::opa_row_filters_restrict_every_query_shape`
- `opa::supported_row_filter_expressions_filter_as_a_where_clause`
- `opa::the_opa_policy_decides_each_fixture_tables_query`
- `permission_check_decides_every_single_table_shape`
- `permission_check_grants_decide_each_mapped_users_query`
- `permission_check_honors_grants_inherited_from_namespace_warehouse_and_role`
- `permission_check_lists_unreadable_tables_and_refuses_their_queries`
- `permission_check_refuses_a_join_unless_the_user_may_read_both_tables`
- `permission_check_refuses_a_user_with_describe_but_no_select`
- `permission_check_refuses_an_unmappable_user_before_role_assumption`
- `permission_check_refuses_explain_virtual_without_a_grant`
- `permission_check_refuses_the_same_query_once_a_grant_is_revoked`
- `permission_check_refuses_when_the_connection_cannot_inspect_permissions`
- `permission_check_sees_the_user_who_queries_a_view_not_its_owner`

Local suite (`make test-e2e` with the filter `export::`), 13 tests:

- `export::export_errors_carry_no_connection_password`
- `export::export_failed_single_commit_leaves_no_table`
- `export::export_missing_script_grant_fails_named`
- `export::export_plain_http_needs_allow_http`
- `export::export_refuses_an_opa_checked_connection`
- `export::export_refuses_invalid_statements_before_reading`
- `export::export_refuses_the_permission_fields_the_adapter_refuses`
- `export::export_refuses_unwritable_connections_and_column_names`
- `export::export_role_user_exports_rows`
- `export::export_single_commit_on_catalog_refusing_stage_create_fails`
- `export::export_through_azure_storage_into_an_s3_location_is_refused_naming_the_scheme`
- `export::export_writer_layout_sets_writer_count`
- `export::export_writes_every_source_row`

### Manual Tests

| Test | Result |
|------|--------|
| First export into `demo.t_1797929355` as a user whose principal holds `create` on `demo` | ✓ `1 statement executed, 0 failed` |
| The same export again | ✓ Refused: `Exasol user 'LK_PERM_EXPWRITER', mapped by 'user_mapping' to the Lakekeeper principal 'oidc~lk.expwriter@lakehouse.test', lacks the action commit on table demo.t_1797929355, which a Lakekeeper grant such as modify includes` |
| Export into `demo.t_1797929355b` as a user without any grant | ✓ Refused: `lacks the action create_table on namespace demo`; the catalog answers 404 for the table |
| Replay limit: two direct calls with one validly signed `create` spec, as a user who holds only `create` | ✓ As documented: both calls wrote their row. An `EXPORT` into the same table was then refused for `commit` |

## Tool Evidence

### Linter

```
make fmt-check lint: exit 0
warning: unused workspace dependency `thiserror` (Cargo.toml, not touched by this change)
```

### Formatter

```
make fmt-check: no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| export | export-permission-check | An export into an existing table needs commit on that table | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_append_needs_commit` | Pass |
| export | export-permission-check | An export into a new table needs create_table on its namespace | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_new_table_needs_create_table` | Pass |
| export | export-permission-check | An export that creates a namespace needs create_namespace on the nearest existing parent | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_new_namespace_needs_create_namespace_on_the_nearest_parent` | Pass |
| export | export-permission-check | A refused export writes nothing and names the user, the target, and the missing action | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refusal_writes_nothing` | Pass |
| export | export-permission-check | A direct call with a writer spec that no export generated is refused | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_a_handwritten_writer_spec` | Pass |
| export | export-permission-check | Every writer asks Lakekeeper before it opens the table | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_a_writer_after_the_grant_is_revoked`, `export_permission_refuses_an_appending_writer_after_the_grant_is_revoked` | Pass |
| export | export-permission-check | A user that user_mapping cannot map is refused before any request | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_an_unmappable_user_before_role_assumption` | Pass |
| export | export-permission-check | A check that Lakekeeper does not answer refuses the export | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_permission_refuses_when_the_connection_cannot_inspect_permissions` | Pass |
| export | export-permission-check | The export refuses the permission fields that the adapter refuses | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_the_permission_fields_the_adapter_refuses` | Pass |
| export | export-permission-check | An export through an OPA_TRINO CONNECTION is refused | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_an_opa_checked_connection` | Pass |

The scenario "A CONNECTION that sets permission_check is refused before any data is read" of `export-catalog-storage` is removed, and no test names it.

## Notes

- The tests ran against Lakekeeper v0.15.3, the version the stack pins. The plan's § Context cites v0.13.1. The E2E tests show the same grant behavior on v0.15.3.
- A user who holds the signed writer spec of their own export can append to the table that export created, without `modify`, while they hold `create`. `docs/security.md` states this limit.
- The version is not bumped, by project rule.
