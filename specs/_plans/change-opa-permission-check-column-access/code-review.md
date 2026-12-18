# Code Review Findings: change-opa-permission-check-column-access

## Summary
- Files reviewed: 19
- Total findings: 8

`cargo test --workspace --lib` (exit 0, 0 failures) and `make fmt-check lint` (exit 0) pass on the working tree. The E2E suites were not run in this review.

## Findings

### crates/lakehouse-engine/src/adapter/statement_state.rs

#### [SPECULATIVE_CODE] The merge of two virtual tables over one source table cannot add a column
- Location: `StatementCatalog::admit`, the `if let Some(read) = unchecked.iter_mut().find(..)` branch and its comment "Two virtual tables over one source table are asked about together, as one table."
- Issue: Within one virtual schema a source table maps to exactly one Exasol table name (`flatten_table_name` is deterministic, and `reject_name_collisions` rejects two sources on one name), so two distinct `VirtualTable`s with one source name cannot reach `admit`. The branch is only reached when Exasol lists the same table twice, and then `read_columns` returns the identical set, so the `extend` never adds a column. The extend logic is speculative, and if it ever did run it would break the spec's "in the table's declared order" rule by appending after the first table's columns.
- Fix: In `StatementCatalog::admit`, replace the `find`/`extend` branch with `if unchecked.iter().any(|read| read.table.source.name == *source) { continue; }` placed before the `needs_check` test, and change the comment to "A table that the request lists twice is asked about once."

### crates/lakehouse-engine/src/adapter/permission.rs

#### [DUPLICATED_DECISION] The rule for lower-casing a column for OPA lives in two crates
- Location: `PermissionGate::denial_label`, `columns.iter().map(|c| c.to_lowercase())`
- Issue: The denial must name the columns "lower-cased as OPA received them", but the lower-casing that OPA receives is decided in `lakehouse-catalog/src/opa.rs` `select_from_columns` (`c.to_lowercase()`). The same decision is written twice, so a change to the fold in `opa.rs` leaves the error naming columns OPA never received.
- Fix: In `crates/lakehouse-catalog/src/opa.rs` add `pub fn trino_name(name: &str) -> String { name.to_lowercase() }` with the existing "Trino lower-cases schema, table, and column names" comment, call it for the column, schema, and table names in `select_from_columns`, export it from the crate next to `opa_read_decisions`, and call it in `PermissionGate::denial_label` in place of `c.to_lowercase()`.

### crates/lakehouse-engine/src/adapter/pushdown/request_tests.rs

#### [SCENARIO_TAG_ON_NON_SOLE_PROOF] A unit test carries the line of a scenario that E2E tests prove
- Location: `the_read_columns_of_a_table_are_the_columns_its_clauses_reference`, line `/// Scenario: The adapter sends Trino's authorization input for reading a table`
- Issue: `specs/testing.md` § Coverage rule: "A unit test carries the line only when it is the scenario's one proof." `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table` and `opa_check_sends_the_configured_trino_catalog_name` carry this scenario.
- Fix: Delete the `/// Scenario: ...` line above `the_read_columns_of_a_table_are_the_columns_its_clauses_reference`.

#### [DUPLICATE_LAYER] Unit cases repeat what the E2E tests prove
- Location: `the_read_columns_of_a_table_are_the_columns_its_clauses_reference`, the cases "an empty select list reads no column", "a join condition", and "a join condition and the select list"
- Issue: The plan limits this case table to what no fixture can reach (a refused column, the source name `Straße` under `STRASSE`), and `specs/testing.md` § Testing strategy tests each behavior at one layer. `[]` for `COUNT(*)` is proved by `opa_check_decides_every_query_shape` and `opa_check_decides_the_columns_a_query_reads` (`SELECT 1`, `COUNT(*)`), and per-table join attribution by the join rows of those tests (`ON a.name = b.secret`, the self-join, `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog`). No case uses a refused column or `Straße`.
- Fix: Delete those three rows of the case table, the `region` and `join` bindings, and the imports that only they use (`inner_join`, `predicate_equal`, and `table_ref` if `over_sales` no longer needs it).

### crates/lakehouse-engine/src/adapter/statement_state_tests.rs

#### [SCENARIO_TAG_ON_NON_SOLE_PROOF] A unit test carries the line of a scenario that E2E tests prove
- Location: `a_pushdown_reuses_only_an_identical_allowed_column_set`, line `/// Scenario: A later pushdown reuses a decision only for the same column set`
- Issue: `a_later_pushdown_asks_opa_about_its_whole_column_set` and the new rows of `an_opa_checked_statement_asks_once_per_new_table` prove the scenario end to end, so the unit test is not its one proof (`specs/testing.md` § Coverage rule).
- Fix: Delete the `/// Scenario: ...` line above `a_pushdown_reuses_only_an_identical_allowed_column_set`.

### crates/lakehouse-engine/src/adapter/permission_tests.rs

#### [SCENARIO_TAG_ON_NON_SOLE_PROOF] The added scenario line names a scenario that E2E tests prove
- Location: `a_denial_names_the_user_the_principal_and_each_denied_table_once`, the added line `/// Scenario: A denial by OPA refuses the whole query`
- Issue: `the_opa_policy_decides_each_fixture_tables_query` and `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog` carry this scenario, so the unit test is not its one proof (`specs/testing.md` § Coverage rule).
- Fix: Delete the added line `/// Scenario: A denial by OPA refuses the whole query`.

### crates/lakehouse-engine/src/adapter/pushdown/joins/rendering_tests.rs

#### [OBSOLETE_TEST] The renamed fold test only restates `str::to_uppercase`
- Location: `the_all_columns_collector_folds_through_unicode`
- Issue: The test existed to show that the joins module's ASCII fold differed from `collect_all_column_names`. With `possible_side_column_names` removed, what remains asserts that `collect_all_column_names`, a `map(Column::upper_name)` over `str::to_uppercase`, turns `ß` into `SS`. That is standard-library behavior (`specs/testing.md` § Testing strategy: "No test restates standard-library behavior"), and the test sits in the joins rendering tests although the function lives in `support.rs`.
- Fix: Delete `the_all_columns_collector_folds_through_unicode` and the import `use super::super::super::support::collect_all_column_names;` at the top of the file.

### crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs

#### [MISSING_SCENARIO_TAG] Two tests that the plan lists as proofs lack the scenario line
- Location: `opa_check_decides_every_query_shape` and `an_opa_checked_statement_asks_once_per_new_table`
- Issue: The plan's coverage table names `opa_check_decides_every_query_shape` as the proof of the clause "a user whom the policy denies the whole table SHALL receive that denial also for `SELECT COUNT(*)`" of "OPA decides the columns that a query reads", and `an_opa_checked_statement_asks_once_per_new_table` as a proof of "A later pushdown reuses a decision only for the same column set" (its subset rows). Neither test carries those lines (`AGENTS.md` § Code style).
- Fix: Add `/// Scenario: OPA decides the columns that a query reads` above `opa_check_decides_every_query_shape`, and `/// Scenario: A later pushdown reuses a decision only for the same column set` above `an_opa_checked_statement_asks_once_per_new_table`.

#### [VACUOUS_ASSERTION] Four refused rows assert that the pushdown SQL contains the empty string
- Location: `opa_check_decides_the_columns_a_query_reads`, the `refused` rows whose third value is `""` (`SELECT secret`, `SELECT *`, the self-join, `SELECT secret, id, secret`), and the loop's `assert!(pushdown.contains(pushed), ..)`
- Issue: `pushdown.contains("")` is always true, so those rows run an `EXPLAIN VIRTUAL` round trip that asserts nothing.
- Fix: Change the third tuple element to `Option<&str>`, write `None` for the four rows and `Some("...")` for the others, and in the loop run `explain_virtual_sql` and the `contains` assertion only inside `if let Some(pushed) = pushed`.
