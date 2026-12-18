# Verification Report: change-opa-permission-check-column-access

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | The OPA check asks `SelectFromColumns` about only the columns a pushdown reads, reuses a decision only for an identical column set within a statement, and names each denied table's requested columns. Every affected E2E test and every unit test passes |
| Code review | 8 findings — 8 fixed |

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
| Unit | 91.29% (lines, `cargo llvm-cov --workspace --lib`) |
| Integration | Not measured: the E2E suite runs the `.so` inside Exasol |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit | 2175 | 2175 | 0 |
| Integration | 27 | 27 | 0 |

The integration runs are the Lakekeeper suite filtered to `opa` (13), `permission_check` (13, one of which also matches `opa`), and `a_statement_sends_one_token_request_and_one_batch_check_per_new_table` (1), run through `make test-e2e-lakekeeper E2E_CARGO_FLAGS=<filter>` on the local stack after `make cross-udf-build`.

### Manual Tests

Run with `exapump sql` as `LK_OPA_READER` on `LK_OPA_CHECKED`, a virtual schema over the namespace `opa` with `"permission_check": "OPA_TRINO"`.

| Test | Result |
|------|--------|
| `SELECT id, name FROM LK_OPA_CHECKED.DENIED_COLUMN ORDER BY id` | ✓ 4 rows |
| `SELECT COUNT(*) FROM LK_OPA_CHECKED.DENIED_COLUMN` | ✓ `4` |
| `SELECT id FROM LK_OPA_CHECKED.DENIED_COLUMN WHERE secret IS NULL` | ✓ Refused: names `LK_OPA_READER`, `lk.opa_reader@lakehouse.test`, and `opa.denied_column (columns id, secret)` |
| `SELECT * FROM LK_OPA_CHECKED.DENIED_COLUMN` | ✓ Refused: `opa.denied_column (columns id, name, amount, secret)` |
| D10: `SELECT id FROM <vs>.DENIED_COLUMN` on a checked virtual schema with `EXCLUDED_CAPABILITIES = 'SELECTLIST_PROJECTION'` | ✓ Refused: `opa.denied_column (columns id, name, amount, secret)`. Documented in `docs/security.md` § Limits of the OPA check |
| D13: `SELECT id FROM (SELECT id, secret FROM LK_OPA_CHECKED.DENIED_COLUMN) ORDER BY id` | ✓ 4 rows, because Exasol pushes only `id`. The same subquery with `WHERE secret IS NOT NULL` is refused with `(columns id, secret)`. Documented in `docs/security.md` § Limits of the OPA check |

## Tool Evidence

### Linter

```
make lint: exit 0, no warnings
```

### Formatter

```
make fmt-check: exit 0, no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| access-control | opa-permission-check | The adapter sends Trino's authorization input for reading a table | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table`, `opa_check_sends_the_configured_trino_catalog_name` | Pass |
| access-control | opa-permission-check | The adapter sends Trino's authorization input for reading a table (refused column, `Straße` under `STRASSE`) | `crates/lakehouse-engine/src/adapter/pushdown/request_tests.rs` | `the_read_columns_of_a_table_are_the_columns_its_clauses_reference` | Pass |
| access-control | opa-permission-check | OPA decides the columns that a query reads | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_the_columns_a_query_reads`, `opa_check_decides_every_query_shape` | Pass |
| access-control | opa-permission-check | OPA decides every table before the statement first reads it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_every_query_shape`, `an_opa_checked_statement_asks_once_per_new_table` | Pass |
| access-control | opa-permission-check | A later pushdown reuses a decision only for the same column set | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `a_later_pushdown_asks_opa_about_its_whole_column_set`, `an_opa_checked_statement_asks_once_per_new_table` | Pass |
| access-control | opa-permission-check | A later pushdown reuses a decision only for the same column set (reuse rule case table) | `crates/lakehouse-engine/src/adapter/statement_state_tests.rs` | `a_pushdown_reuses_only_an_identical_allowed_column_set` | Pass |
| access-control | opa-permission-check | A denial by OPA refuses the whole query | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog`, `the_opa_policy_decides_each_fixture_tables_query` | Pass |
| access-control | opa-permission-check | A denial by OPA refuses the whole query (denial text per policy) | `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `a_denial_names_the_user_the_principal_and_each_denied_table_once` | Pass |
| access-control | opa-permission-check | The OPA policy decides a live Exasol user's query | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `the_opa_policy_decides_each_fixture_tables_query` | Pass |
| access-control | lakekeeper-permission-decisions | One batch-check per pushdown decides every table that no earlier pushdown of the statement checked (regression: two column sets of one table send one batch-check) | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `a_statement_sends_one_token_request_and_one_batch_check_per_new_table` | Pass |

## Notes

- The unit tests that back E2E-proven scenarios carry no `/// Scenario:` line, per `specs/testing.md` § Coverage rule.
- The E2E suites must run through `make test-e2e-lakekeeper`, which exports the stack slot's ports. A bare `cargo test` against a non-zero `LH_STACK_SLOT` targets slot 0's port and fails.
