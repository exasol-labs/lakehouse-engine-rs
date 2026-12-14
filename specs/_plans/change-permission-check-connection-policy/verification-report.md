# Verification Report: change-permission-check-connection-policy

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | The permission policy is read from the CONNECTION payload, the adapter and the export refuse unknown payload fields, and every suite is green |
| Code review | 4 findings — 4 fixed |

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
| Unit (`cargo test --workspace --lib`) | 2155 | 2155 | 0 |
| Integration (`make e2e-up test-e2e`) | 476 | 476 | 0 |
| Integration (`make lakekeeper-up test-e2e-lakekeeper`) | 63 | 63 | 0 |

### Manual Tests

| Test | Result |
|------|--------|
| `CREATE VIRTUAL SCHEMA` through a CONNECTION with `"permision_check"` | ✓ `CONNECTION 'C_TYPO' password: unknown field 'permision_check' (did you mean 'permission_check'?)`, no value |
| `SELECT COUNT(*)` on the Lakekeeper virtual schema as `LK_PERM_UNKNOWN`, whose principal holds no grant | ✓ the denial names the user, the principal `oidc~lk.unknown@lakehouse.test`, and `e2e_lakehouse.events` |
| As `LK_PERM_DENIED` with `ALTER` on the virtual schema only: `ALTER CONNECTION`, `REFRESH`, `SELECT` | ✓ `insufficient privileges for altering connection` (42500); the refresh succeeds; the `SELECT` is still denied |
| `EXPORT ... INTO SCRIPT LHVS.LAKEHOUSE_EXPORT` through a CONNECTION that sets `permission_check` | ✓ `CONNECTION 'EXPORT_E2E_PERMISSION_CREDS' sets permission_check, but the export does not apply the permission check` |
| `CREATE VIRTUAL SCHEMA ... SESSION_TIME_ZON = 'UTC'` | ✓ `unknown property 'SESSION_TIME_ZON' (did you mean 'SESSION_TIME_ZONE'?)` |
| `make test-e2e-lakekeeper` (batch-check and session tests with the policy in the payload) | ✓ 63 passed |
| A 5,000-entry lookup template in a CONNECTION payload (intent D7) | ✓ Exasol stores a 225,109-character password, and passwords up to the 2,025,109 characters probed; `CREATE VIRTUAL SCHEMA` reads and compiles the template and refuses only at the later URI check, so `docs/security.md` states no length limit |

## Tool Evidence

### Linter

```
make lint: exit 0, no warnings (clippy --all-targets --all-features)
```

### Formatter

```
make fmt-check: exit 0, no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| vs-adapter | lakekeeper-permission-check | A CONNECTION without permission_check leaves every request unchanged and contacts no management API | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `an_absent_permission_check_is_off_and_compiles_nothing` | Pass |
| vs-adapter | lakekeeper-permission-check | Invalid permission fields are rejected before the catalog is contacted | `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `alter_connection_rotates_the_secret_and_keeps_the_grants` | Pass |
| vs-adapter | lakekeeper-permission-check | The check is accepted only for an Iceberg REST catalog URI that ends in /catalog | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs`, `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `malformed_connections_are_rejected_at_create_virtual_schema`, `alter_connection_rotates_the_secret_and_keeps_the_grants` | Pass |
| vs-adapter | lakekeeper-permission-check | user_mapping maps the querying user to a principal | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `a_template_maps_the_user_to_a_principal` | Pass |
| vs-adapter | lakekeeper-permission-check | A user that user_mapping cannot map is refused before any request | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `permission_check_refuses_an_unmappable_user_before_role_assumption` | Pass |
| vs-adapter | lakekeeper-permission-check | The adapter trusts the template author and evaluates no user name as template text | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `a_user_name_is_data_and_never_template_text` | Pass |
| vs-adapter | lakekeeper-permission-check | Grants on the mapped principal decide a live Exasol user's query | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `permission_check_grants_decide_each_mapped_users_query` | Pass |
| vs-adapter | lakekeeper-permission-check | A user who can alter the virtual schema but not its CONNECTION cannot switch the check off | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `permission_check_lists_unreadable_tables_and_refuses_their_queries` | Pass |
| connection | connection-credentials | A CONNECTION payload with an unknown field is refused | `crates/lakehouse-e2e/tests/e2e_local/export.rs`, `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `export_refuses_unwritable_connections_and_column_names`, `alter_connection_rotates_the_secret_and_keeps_the_grants` | Pass |
| connection | connection-credentials | Every field a CONNECTION reader reads is known under every catalog kind | `crates/lakehouse-engine/src/connection_tests.rs` | `every_field_a_reader_reads_is_known` | Pass |
| export | export-catalog-storage | A CONNECTION that sets permission_check is refused before any data is read | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_unwritable_connections_and_column_names` | Pass |
| vs-properties | property-name-validation | The error suggests the nearest known name for a close misspelling | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `create_suggests_the_nearest_known_property_name` | Pass |
| vs-properties | property-name-validation | Every property the adapter reads is known under every catalog kind | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `create_accepts_every_known_property_name` | Pass |
| vs-properties | property-name-validation | Pushdown and drop never validate properties | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `stray_persisted_properties_block_refresh_but_not_queries` | Pass |
| catalog | catalog-http-resilience | Every catalog request kind is bounded and retried | `crates/lakehouse-catalog/src/lakekeeper_tests.rs` | `a_batch_check_answered_503_once_succeeds_at_the_second_attempt` | Pass |
| catalog | pushdown-catalog-session | The Lakekeeper permission check reuses the statement's one catalog session | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `a_statement_sends_one_token_request_and_one_batch_check_per_new_table` | Pass |
| file-planning | pushdown-format-neutral-resolution | Every pushdown request shape plans each table from its file list and its column notes | `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `unity_delta_join_and_aggregate_pushdown_return_correct_rows` | Not run (Unity suite; delta changes Background wording only) |

## Notes

- The new E2E cases are rows of existing case tables: the export refusal table, the CONNECTION rotation test, the direct-storage malformed-CONNECTION table, and the Lakekeeper list-and-refresh test. The one new E2E test is `permission_check_refuses_an_unmappable_user_before_role_assumption`; no old test proved that scenario, so none was removed.
- The Unity suite was not run. The `file-planning/pushdown-format-neutral-resolution` delta only rewords the scenario's catalog-kind gating example.
- Each local suite needs its own stack target: `make e2e-up` seeds the Spark fixtures that `lakekeeper-up` does not, and `make lakekeeper-up` restores the proxy routes that `e2e-up` drops.
