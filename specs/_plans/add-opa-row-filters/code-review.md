# Code Review Findings: add-opa-row-filters

## Summary
- Files reviewed: 47
- Total findings: 11

`cargo test --workspace --lib row_filter` (15 tests) and `make fmt-check lint` both exit 0. The row filter reaches every scan and never the wrapper on each plan path read: single scan, plain fan-out, inner pair, and the left outer pair's padded leg through the pair condition. A pair that does not render falls back to the N-scan, where the filter returns to the plain scans.

## Findings

### crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs

#### [MISSING_PLANNED_TEST] The request order and the reuse of a decision under a row filter are not proved
- Location: `opa_row_filters_are_asked_once_per_table_with_trinos_input`, line 983
- Issue: The test counts only `GetRowFilters` POSTs. Two parts of the plan's Verification have no test. First, the scenario clause that `GetRowFilters` is sent "before the `AccessCatalog` and `SelectFromColumns` requests that admit the table" (the plan's proxy-log entry says "before `AccessCatalog`"). Second, the plan's `statement_state_tests.rs` entry: under a row filter, a second identical request of the statement asks for no decision. The diff to `statement_state_tests.rs` only changes call signatures. Nothing fails if `admit` asks OPA's policy before the row filters, or compares a column set without the filter's columns.
- Fix: In `opa_row_filters_are_asked_once_per_table_with_trinos_input`, for the `UNION ALL` shape on `VS_FILTERED_PROXY`, capture the log with `stack::proxy_log_during` instead of `count_proxy_requests`. Assert three things: `request_count(&log, &format!("POST {policy_uri}"))` is 4 (one `AccessCatalog` and one `SelectFromColumns` for `filtered`, whose two branches both read `["id", "region"]`, and the same two for `allowed`); `request_count(&log, &format!("POST {row_filters_uri}"))` is 2; and `log.find(&format!("POST {row_filters_uri}"))` is less than `log.find(&format!("POST {policy_uri}"))`.

#### [HARDCODED_FIXTURE_VALUE] The other identity is spelled out instead of derived
- Location: `a_row_filter_for_another_identity_refuses_the_query`, line 948
- Issue: `json!("lk.opa_row_reader@lakehouse.test")` repeats the mapping that `trino_user` owns, which the same test already calls for `PROBE`. A changed `user_mapping` template would make this case pass or fail for the wrong reason.
- Fix: Replace `json!("lk.opa_row_reader@lakehouse.test")` with `json!(trino_user(ROW_READER))`.

### crates/lakehouse-engine/src/adapter/permission_tests.rs

#### [SCENARIO_LINE_ON_NON_SOLE_PROOF] A unit test carries a scenario line that an E2E test also proves
- Location: line 402, `a_row_filter_for_another_identity_is_refused`
- Issue: `specs/testing.md` § Coverage rule: "A unit test carries the line only when it is the scenario's one proof." The E2E test `a_row_filter_for_another_identity_refuses_the_query` carries and proves the same scenario.
- Fix: Delete the line `/// Scenario: A row filter that names another identity refuses the query` above `a_row_filter_for_another_identity_is_refused`.

#### [STRUCT_LITERAL_OVER_BUILDER] Expected trees are built as nested struct literals
- Location: `the_row_filters_of_a_table_combine_with_and_as_the_querying_user`, lines 363 to 374
- Issue: `specs/testing.md` § Test code: tests build column nodes through the support builders, not struct literals. The `region` and `id` trees spell out `vs_expression::Expr::Compare { .. }` and `Box::new(vs_expression::Expr::Column(..))`. The neighboring pushdown tests build the same trees with `ast(&compare("predicate_equal", col("REGION"), str_lit("EU")))` from `crate::adapter::pushdown::test_support`.
- Fix: Import `crate::adapter::pushdown::test_support::{ast, col, compare, is_not_null, str_lit}`. Set `let region = ast(&compare("predicate_equal", col("REGION"), str_lit("EU")));` and `let id = ast(&is_not_null(col("ID")));`.

### crates/lakehouse-engine/src/adapter/pushdown/request_tests.rs

#### [SCENARIO_LINE_ON_NON_SOLE_PROOF] A unit test carries a scenario line that an E2E test also proves
- Location: line 131, `a_row_filters_columns_join_the_read_columns_once_each_in_declared_order`
- Issue: The E2E test `a_row_filters_columns_join_the_select_from_columns_set` carries and proves "A row filter's columns join the table's SelectFromColumns column set". `specs/testing.md` § Coverage rule allows the line on a unit test only when that test is the scenario's one proof.
- Fix: Delete the line `/// Scenario: A row filter's columns join the table's SelectFromColumns column set` above the test.

#### [STRUCT_LITERAL_OVER_BUILDER] The row filter tree is a struct literal although the file uses the builder
- Location: line 138
- Issue: `Expr::IsNotNull(Box::new(Expr::Column(Column::new("SECRET"))))` spells out the tree. The same file already builds `is_not_null(sales_col("SHAPE"))` through the support builders.
- Fix: Replace the line with `let secret = ast(&is_not_null(col("SECRET")));`, add `ast` and `col` to the existing `crate::adapter::pushdown::test_support` import, and remove the `use vs_expression::Column;` this leaves unused.

### crates/lakehouse-engine/src/adapter/pushdown/request.rs

#### [COMMENT_WIDTH] A doc comment line overruns the file's width
- Location: line 58, the doc comment of `read_columns`
- Issue: The edited line is 113 characters. The rest of the comment wraps at 100.
- Fix: Rewrap the three-line doc comment of `read_columns` at 100 characters.

### crates/lakehouse-engine/src/adapter/permission.rs

#### [DUPLICATED_SETUP] The OPA check input is built twice, and the row-filter request carries the policy address
- Location: `PermissionGate::authorize` line 316 and `PermissionGate::row_filter` line 371
- Issue: Both build `OpaReadCheck { policy_uri, trino_catalog: trino_catalog.as_deref().unwrap_or(&creds.warehouse), trino_user: &self.principal }`. The `warehouse` default is therefore written in two places. `opa_row_filters` reads only `trino_catalog` and `trino_user` from that check. It is handed `policy_uri` only because `OpaReadCheck` holds it, and the catalog unit test passes `check("unused")` for the same reason.
- Fix: Add `fn opa_check<'a>(&'a self, policy_uri: &'a str, trino_catalog: &'a Option<String>, creds: &'a ConnectionCreds) -> OpaReadCheck<'a>` to `PermissionGate`, returning that struct, and call it from both `authorize` and `row_filter`.

### crates/lakehouse-engine/src/adapter/statement_state.rs

#### [SERIAL_ROUND_TRIPS] Row filters are asked one table after another
- Location: `StatementCatalog::admit`, lines 187 to 189
- Issue: The `for` loop awaits each table's `GetRowFilters` request before it sends the next. A join of N distinct tables pays N sequential OPA round trips on every first request. Against a silent OPA it also pays N sequential timeouts before it refuses. `opa_read_decisions` sends its requests concurrently with `try_join!`, and `plan_join` resolves its legs with `try_join_all`.
- Fix: Replace the loop with `let filters = futures::future::try_join_all(request.involved_tables().iter().map(|table| self.row_filter(gate, table))).await?;`. `try_join_all` keeps the order, and a self-join's references share one `OnceCell`, so the per-table request count is unchanged.

### crates/lakehouse-engine/src/adapter/pushdown/scan_catalog.rs

#### [UNTESTED_ERROR_PATH] The refusal of a kind without row filters has no test
- Location: default `ScanCatalog::row_filter`, line 52
- Issue: The default refuses so that a gated request under a kind without a check reads no table unfiltered. Its counterpart, the default `authorize`, is pinned by `a_kind_that_runs_no_check_admits_no_table_so_none_is_read` in `statement_state_tests.rs`. No test reaches this refusal, so a default changed to `Ok(None)` would pass.
- Fix: In `statement_state_tests.rs`, add a test beside `a_kind_that_runs_no_check_admits_no_table_so_none_is_read`. Use the same `CatalogKind::DirectStorage` connection, with `connection.permission` parsed from OPA fields that set `opa_row_filters_uri`. Assert that `statement.admit(..)` fails with an error containing `applies no row filter` and the table's source name.

### crates/lakehouse-catalog/src/opa.rs

#### [MISLEADING_ERROR_TEXT] The URL error for opa_row_filters_uri gives the allow decision as its example
- Location: `check_opa_uri`, line 45
- Issue: The message ends `such as https://opa.internal:8181/v1/data/trino/allow` for both fields, so an operator who mistyped `opa_row_filters_uri` is pointed at the allow decision.
- Fix: In `check_opa_uri`, choose the example by field: `https://opa.internal:8181/v1/data/trino/rowFilters` when `field == ROW_FILTERS_FIELD`, and `https://opa.internal:8181/v1/data/trino/allow` otherwise.

### specs/testing.md

#### [STALE_TESTING_DOC] The OPA fixture description no longer matches the fixture
- Location: § Fixtures, line 156
- Issue: The line reads "The OPA fixture is four tables of one row shape in the namespace `opa`". The change adds a fifth table, `filtered`, with its own schema. It also adds a row-filter rule whose probe user's filters each test PUTs into OPA's data document `lakehouse_e2e/probe_filters`. The doc comment in `opa_fixture.rs` was updated and this file was not.
- Fix: Rewrite the first sentence of that bullet as "The OPA fixture is four tables of one row shape and the row-filtered table `filtered` in the namespace `opa`." Append: "`scripts/opa/lakehouse/row_filters.rego` filters `filtered` per Trino user, and a test sets the probe user's filters by writing OPA's data document `lakehouse_e2e/probe_filters` before it queries."

### scripts/opa/lakehouse/policy.rego

#### [COMMENT_WIDTH] The header comment overruns the file's width
- Location: line 2
- Issue: The edited line is 130 characters. The rest of the header wraps at 100.
- Fix: Rewrap the three-line header comment at 100 characters.
