# Verification Report: add-opa-row-filters

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | Under `OPA_TRINO` with `opa_row_filters_uri`, every scan of a table applies the policy's row filters, and every plan scenario passes its test against the live Lakekeeper stack |
| Code review | 11 findings — 11 fixed |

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
| Unit (`cargo test --workspace --lib`) | 2195 | 2195 | 0 |
| Integration (E2E, Lakekeeper: `make test-e2e-lakekeeper E2E_CARGO_FLAGS=opa`) | 21 | 21 | 0 |
| Integration (E2E, local: `alter_connection_rotates_the_secret_and_keeps_the_grants`, `export_refuses_unwritable_connections_and_column_names`) | 2 | 2 | 0 |

E2E tests run: every `opa::` test of `e2e_lakekeeper_test` (the 13 existing OPA tests and the 8 new row-filter tests), and the two local tests above. The new row-filter tests: `opa_row_filters_restrict_every_query_shape`, `opa_row_filters_combine_with_and_and_an_empty_list_filters_nothing`, `supported_row_filter_expressions_filter_as_a_where_clause`, `an_unsupported_row_filter_refuses_the_query`, `an_unreadable_row_filter_answer_refuses_the_query`, `a_row_filter_for_another_identity_refuses_the_query`, `a_row_filters_columns_join_the_select_from_columns_set`, `opa_row_filters_are_asked_once_per_table_with_trinos_input`.

### Manual Tests

| Test | Result |
|------|--------|
| `make lakekeeper-up`, then as `LK_OPA_ROW_READER`: `SELECT region, COUNT(*) FROM LK_OPA_FILTERED.FILTERED GROUP BY region` | ✓ one row, `EU,3` |
| `curl -X POST localhost:28391/v1/data/lakehouse/rowFilters` with the row reader's `GetRowFilters` input | ✓ `{"result":[{"expression":"region = 'EU'"}]}` |
| `CREATE CONNECTION` with `OPA_TRINO` and `"opa_row_filters_uri": "ftp://x"`, then `CREATE VIRTUAL SCHEMA` | ✓ `CONNECTION 'MANUAL_RF_CONN': field 'opa_row_filters_uri' must be an absolute http or https URL without user information` |
| Probe user under the filter `region = 'NOWHERE'`: `SELECT COUNT(*) FROM LK_OPA_FILTERED.FILTERED` | ✓ `0`, no error |
| `SELECT COUNT(*) FROM LK_OPA_LAKEHOUSE.FILTERED` through a CONNECTION that sets `opa_row_filters_uri` without `permission_check` | ✓ `6`, every row |
| `EXPORT (SELECT * FROM LK_OPA_NATIVE.FILTERED) INTO SCRIPT LHVS.LAKEHOUSE_EXPORT` through `EXPORT_E2E_OPA_URI_CREDS` (sets `opa_row_filters_uri`, no `permission_check`) | ✓ `OK` |

## Tool Evidence

### Linter

```
$ make lint
cargo clippy --workspace --all-targets --all-features -- -D warnings
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.84s
exit 0
```

### Formatter

```
$ make fmt-check
cargo fmt --all -- --check
exit 0
```

### Build

```
$ make cross-udf-build
make: Nothing to be done for `cross-udf-build'.
exit 0 (built by the E2E run's own cross-udf-build prerequisite)
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| access-control | opa-row-filters | The adapter asks OPA for each table's row filters with Trino's input | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_row_filters_are_asked_once_per_table_with_trinos_input` | Pass |
| access-control | opa-row-filters | A row filter's columns join the table's SelectFromColumns column set | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `a_row_filters_columns_join_the_select_from_columns_set` | Pass |
| access-control | opa-row-filters | Row filters restrict the rows of every pushdown shape | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_row_filters_restrict_every_query_shape` | Pass |
| access-control | opa-row-filters | Several row filters combine with AND, and an empty list restricts nothing | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_row_filters_combine_with_and_and_an_empty_list_filters_nothing` | Pass |
| access-control | opa-row-filters | The supported expressions filter as a WHERE clause does | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`; `crates/vs-expression/src/trino_filter_tests.rs` | `supported_row_filter_expressions_filter_as_a_where_clause`; `every_supported_construct_parses_to_its_expression` | Pass |
| access-control | opa-row-filters | A row filter the adapter cannot apply refuses the query | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`; `crates/vs-expression/src/trino_filter_tests.rs` | `an_unsupported_row_filter_refuses_the_query`; `each_unsupported_construct_is_refused_by_name` | Pass |
| access-control | opa-row-filters | A row-filter answer the adapter cannot read refuses the query | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`; `crates/lakehouse-catalog/src/opa_tests.rs` | `an_unreadable_row_filter_answer_refuses_the_query`; `a_row_filter_answer_the_adapter_cannot_read_names_the_address_and_hides_the_token` | Pass |
| access-control | opa-row-filters | A row filter that names another identity refuses the query | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `a_row_filter_for_another_identity_refuses_the_query` | Pass |
| access-control | opa-permission-check | Unusable OPA fields are rejected before any request | `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `alter_connection_rotates_the_secret_and_keeps_the_grants` | Pass |
| access-control | opa-permission-check | OPA fields without OPA_TRINO have no effect | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_fixture_tables_read_in_full_without_a_permission_check` | Pass |
| access-control | opa-permission-check | The adapter sends Trino's authorization input for reading a table | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `a_row_filters_columns_join_the_select_from_columns_set`, `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table` | Pass |
| access-control | opa-permission-decisions | OPA decides every table before the statement first reads it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_every_query_shape`, `opa_row_filters_are_asked_once_per_table_with_trinos_input`, `opa_row_filters_combine_with_and_and_an_empty_list_filters_nothing` | Pass |
| connection | connection-credentials | Every field a CONNECTION reader reads is known under every catalog kind | `crates/lakehouse-engine/src/connection_tests.rs` | `every_field_a_reader_reads_is_known` | Pass |
| export | export-catalog-storage | A CONNECTION that sets permission_check is refused before any data is read | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_unwritable_connections_and_column_names` | Pass |

## Notes

- The plan put "a second identical request of the statement asks for no decision" under a row filter in `statement_state_tests.rs`. A unit test there would need a fake OPA, which `specs/testing.md` keeps out of unit tests. `opa_row_filters_are_asked_once_per_table_with_trinos_input` proves it instead: in a `UNION ALL` whose two branches read the filtered table with one column set, the proxy log holds 4 decision POSTs, not 6, and the first `GetRowFilters` POST precedes the first decision POST. The column-set union is unit-tested in `request_tests.rs` (`a_row_filters_columns_join_the_read_columns_once_each_in_declared_order`).
- The E2E policy serves the probe user's filters from OPA's data document `lakehouse_e2e/probe_filters`, which each test sets with a PUT before it queries. A restart of the `opa` container clears it, and the probe user then has no filter.
- `make e2e-up` on a running Lakekeeper stack recreates the proxy without the Lakekeeper overlay's `-via-proxy` hosts, which fails every proxied Lakekeeper test. `make lakekeeper-up` restores it.
- Coverage was not measured. The plan's checklist does not require it.
