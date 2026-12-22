# Verification Report: add-export-lakekeeper-permission-check

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | An export through a CONNECTION with `permission_check = 'LAKEKEEPER'` writes only where the exporting user's Lakekeeper principal may write, and a direct call of the writer cannot skip the check |
| Code review | 4 findings, 4 fixed. None was a correctness or security defect |
| Reuse | The policy fields and `user_mapping` reader moved out of the adapter and shared with the export; the batch-check request, answer, and refusal code; HKDF-SHA256 and its HMAC from the installed `hkdf`; the E2E helpers `ExportRoute`, `assert_refused_before_reading`, `failing_source`, `table_metadata`, and `AuthzFixture` |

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
| Unit (`cargo test --workspace`) | 2354 | 2354 | 2 |
| Integration, Lakekeeper stack | 59 | 59 | 0 |
| Integration, local stack | 39 | 39 | 0 |

The two ignored tests are the micro-benchmarks `bench_emit_only` and `bench_scan_only`.

E2E tests that ran, by filter. The full suites did not run.

- `make test-e2e-lakekeeper`: `export_permission::`, `export_write::`, `permission_check_`, `authz_`, `opa::`
- `make test-e2e`: `export::`, `export_append::`, `export_partition::`, `credential_exposure::`

In the combined Lakekeeper run, 57 tests passed and `opa::an_opa_checked_statement_asks_once_per_new_table` and `opa::opa_row_filters_are_asked_once_per_table_with_trinos_input` failed, because `make e2e-up` had recreated the shared proxy container without the Lakekeeper stack's host names (`Could not retrieve address info for keycloak-via-proxy`). After `make lakekeeper-up` restored the proxy, all 21 `opa::` tests passed on the same build.

`authz_batch_check_fixtures_match_live_contract` ran twice with `LH_LAKEKEEPER_FIXTURE_CAPTURE=1`. The second run changed no fixture file.

### Manual Tests

| Test | Result |
|------|--------|
| `ALICE` exports into `manual.t` without a grant | ✓ Refused: names `ALICE`, `oidc~alice@lakehouse.test`, `namespace 'manual'`, and `create_table` |
| The same export after `create` on the namespace `manual` | ✓ Succeeds, and the table's snapshot has `total-records` 1 |
| The same export through a CONNECTION with `OPA_TRINO` | ✓ Refused: `CONNECTION 'OPA_CREDS' sets permission_check = 'OPA_TRINO', but the export applies only the LAKEKEEPER permission check` |

Current user (intent D12), observed on Exasol Nano 2026.2.0: the statement's first call and its writer reported the same user, `SYS` for an export by `SYS` and `D12_ALICE` for an export by `D12_ALICE`.

## Tool Evidence

### Linter

```
make fmt-check lint: exit 0
cargo clippy --workspace --all-targets --all-features -- -D warnings: no errors
```

### Formatter

```
cargo fmt --check: no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| access-control | export-permission-check | An export asks Lakekeeper for the one right its target needs | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_succeeds_with_exactly_the_right_its_target_needs`, `export_from_a_view_checks_the_user_who_exports_not_the_views_owner` | Pass |
| access-control | export-permission-check | A denied export writes nothing and names the missing right | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_without_the_right_writes_nothing_and_names_it`, `export_from_a_view_checks_the_user_who_exports_not_the_views_owner` | Pass |
| access-control | export-permission-check | A table that an export creates gives the exporting user no right on it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_into_its_own_new_table_needs_a_commit_grant` | Pass |
| access-control | export-permission-check | A right revoked after the statement started refuses the writers | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_writers_refuse_a_right_revoked_after_the_start` | Pass |
| access-control | export-permission-check | A direct call of the writer cannot skip the check | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_writer_refuses_a_spec_no_export_signed` | Pass |
| access-control | export-permission-check | A writer spec's signature covers the user, the CONNECTION, and every field | `crates/lakehouse-engine/src/export/export_tests.rs` | `a_signature_holds_only_for_its_user_password_and_unchanged_spec` | Pass |
| access-control | export-permission-check | A failed check refuses the export and names the cause | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_refuses_when_the_connection_cannot_inspect_the_target`, and unit `an_export_answer_is_read_only_when_it_answers_the_one_check` | Pass |
| access-control | export-permission-check | manage_grants on a namespace is enough for exports into it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_needs_grant_inspection_only_on_the_target_namespace` | Pass |
| access-control | export-permission-check | The export refuses the permission fields that the virtual schema refuses | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_and_virtual_schema_refuse_the_same_permission_fields` | Pass |
| access-control | export-permission-check | An exporting user that user_mapping cannot map is refused before any request | `crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs` | `export_refuses_an_unmappable_user_before_role_assumption` | Pass |
| access-control | export-permission-check | A CONNECTION with permission_check OPA_TRINO is refused | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_an_opa_connection_before_reading` | Pass |

## Notes

- A user who captures the signed writer spec of their own export can replay it with other rows. Lakekeeper is asked again, so the replay reaches only a target the user may write, or the table that export created.
- Without `SINGLE_COMMIT`, a right revoked during an export can leave the rows of writers that already committed.
- `make e2e-up` and `make lakekeeper-up` share the proxy container of a checkout. Run `make lakekeeper-up` again before the Lakekeeper suite when `make e2e-up` ran in between.
