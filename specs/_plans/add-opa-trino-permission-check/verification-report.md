# Verification Report: add-opa-trino-permission-check

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | With `permission_check = 'OPA_TRINO'`, the OPA policy decides every table of a live Exasol user's query, and every scenario of the plan has a passing test |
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
| Unit | 92.63 (lines, host tests of the workspace) |
| Integration | not measured: the E2E suites run the deployed `.so` |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit (`cargo test --workspace`) | 2286 | 2286 | 2 |
| Integration (E2E, only the affected tests) | 39 | 39 | 0 |

The 2 ignored tests are the micro-benchmarks `bench_emit_only` and `bench_scan_only`, which this change does not touch.

E2E runs on Exasol Nano 2026.2.0, arm64:

| Suite | Filter | Passed |
|-------|--------|--------|
| `e2e_lakekeeper_test` | `opa permission_check a_statement_sends_one_token a_union_statement lakekeeper_oauth_batch_check authz` | 35 |
| `e2e_local` | `alter_connection_rotates malformed_connections export_refuses_unwritable` | 3 |
| `e2e_unity_test` | `unity_delta_join_and_aggregate` | 1 |

### Manual Tests

| Test | Result |
|------|--------|
| `SELECT COUNT(*)` on `ALLOWED` as `LK_OPA_READER` | ✓ `4` |
| The same user on `DENIED` and on `ID` of `DENIED_COLUMN` | ✓ Both refused, naming `LK_OPA_READER`, `lk.opa_reader@lakehouse.test`, and the table |
| `"permission_check": "OPA"` | ✓ `unrecognized 'permission_check' value 'OPA'; set it to 'LAKEKEEPER' or 'OPA_TRINO'` |
| `"opa_policy_url"` | ✓ `unknown field 'opa_policy_url' (did you mean 'opa_policy_uri'?)` |
| Query with the `opa` service stopped, then started again | ✓ Refused in 0.1 s, naming `opa_policy_uri` and no token, then `4` |
| `OPA_TRINO` on a direct-storage virtual schema | ✓ `permission_check = 'OPA_TRINO' requires the Iceberg REST catalog kind` |
| `EXPORT` through the `OPA_TRINO` CONNECTION | ✓ Refused, naming the CONNECTION and `permission_check`. A refresh lists no new table |

## Tool Evidence

### Linter

```
cargo clippy --workspace --all-targets --all-features -- -D warnings
    Finished `dev` profile [unoptimized + debuginfo] target(s)
exit 0
```

### Formatter

```
cargo fmt --all -- --check
exit 0
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| vs-adapter | opa-permission-check | Unusable OPA fields are rejected before any request | `e2e_local/credential_exposure.rs`, `e2e_local/direct_storage.rs` | `alter_connection_rotates_the_secret_and_keeps_the_grants`, `malformed_connections_are_rejected_at_create_virtual_schema` | Pass |
| vs-adapter | opa-permission-check | OPA fields without OPA_TRINO have no effect | `e2e_lakekeeper/opa.rs` | `opa_fixture_tables_read_in_full_without_a_permission_check` | Pass |
| vs-adapter | opa-permission-check | A user that user_mapping cannot map to a Trino user is refused before any request | `e2e_lakekeeper/opa.rs` | `opa_check_refuses_an_unmappable_user_before_any_request` | Pass |
| vs-adapter | opa-permission-check | The adapter sends Trino's authorization input for reading a table | `lakehouse-catalog/src/opa_tests.rs`, `e2e_lakekeeper/opa.rs` | `the_input_equals_the_one_trino_sends_for_reading_a_table`, `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table`, `opa_check_sends_the_configured_trino_catalog_name` | Pass |
| vs-adapter | opa-permission-check | OPA decides every table before the statement first reads it | `e2e_lakekeeper/opa.rs` | `an_opa_checked_statement_asks_once_per_new_table`, `opa_check_decides_every_query_shape` | Pass |
| vs-adapter | opa-permission-check | A denial by OPA refuses the whole query | `e2e_lakekeeper/opa.rs` | `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog` | Pass |
| vs-adapter | opa-permission-check | An OPA request without a boolean decision refuses the query | `e2e_lakekeeper/opa.rs`, `lakehouse-catalog/src/opa_tests.rs` | `opa_check_refuses_without_a_boolean_decision`, `an_answer_that_is_not_a_boolean_decision_is_never_an_allow` | Pass |
| vs-adapter | opa-permission-check | The OPA policy decides a live Exasol user's query | `e2e_lakekeeper/opa.rs` | `the_opa_policy_decides_each_fixture_tables_query`, `opa_check_sees_the_user_who_queries_a_view_not_its_owner` | Pass |
| vs-adapter | lakekeeper-permission-check | Invalid permission fields are rejected before the catalog is contacted | `e2e_local/credential_exposure.rs` | `alter_connection_rotates_the_secret_and_keeps_the_grants` | Pass |
| connection | connection-credentials | Every field a CONNECTION reader reads is known under every catalog kind | `lakehouse-engine/src/connection_tests.rs` | `every_field_a_reader_reads_is_known` | Pass |
| catalog | catalog-http-resilience | Every catalog request kind is bounded and retried | `lakehouse-catalog/src/opa_tests.rs` | `an_opa_request_answered_503_once_succeeds_at_the_second_attempt` | Pass |
| catalog | catalog-http-resilience | Every catalog request names the engine in its User-Agent | `lakehouse-catalog/src/catalog_http_tests.rs` | `every_catalog_request_names_the_engine_in_its_user_agent` | Pass |
| file-planning | pushdown-format-neutral-resolution | Every pushdown request shape plans each table from its file list and its column notes | `e2e_unity_test.rs` | `unity_delta_join_and_aggregate_pushdown_return_correct_rows` | Pass |
| export | export-catalog-storage | A CONNECTION that sets permission_check is refused before any data is read | `e2e_local/export.rs` | `export_refuses_unwritable_connections_and_column_names` | Pass |

## Notes

- The authorization input is taken from Trino 476's source, not from a captured request, because the stack runs no Trino.
- Refusals of the Lakekeeper mode for a wrong catalog kind or URI now start with the CONNECTION's name.
- `docs/security.md` documents two limits that the plan's list omits: group rules do not apply, and a wrong `opa_trino_catalog` can allow every table when the bridge runs with `TRINO_ALLOW_UNMANAGED_CATALOGS=true`. The second was observed on an OPA container with that setting.
- The engine version is unchanged.
