# Plan Review Findings: change-opa-permission-check-column-access

## Summary
- Axes checked: 4/4
- Total findings: 8 (Blockers: 1, Findings: 7)
- Intent Fidelity blockers: 0

## Intent Fidelity

No objection to scope. The #751 asks are all covered: the read columns per clause, `SELECT *`, and `[]` for `COUNT(*)` (spec line 26), the denial naming the user, the table, and the read columns (interview Q1, spec line 66), E2E on the OPA fixtures, and `docs/security.md` and the spec. Row filters and masking stay out of scope. The exact-column-set reuse follows the user's last answer (intent.md Q4 and D7, the new scenario at spec lines 51 to 56).

#### [INTENT_DRIFT] FINDINGS
- Location: plan.md § Verification, Scenario Coverage, rows for `opa_tests.rs`, `permission_tests.rs`, and `statement_state_tests.rs`
- Issue: The user chose "trimming unit cases that E2E covers" (intent.md Q6, "All four"). Three planned unit cases conflict with that choice or with `specs/testing.md`:
  1. "plus an `OpaTable` with no column that serializes `"columns": []`". `select_from_columns` builds `columns` with `json!` from a `Vec<String>`, so an empty vec renders `[]` through serde_json. That restates library behavior ("No test restates standard-library behavior"), and the plan says `opa.rs` has "no behavior change".
  2. "the existing denial test, now with the columns per table and a table asked with no column". The E2E rows already observe both: D12's `assert_refused` checks each table's columns, and `SELECT COUNT(*) FROM {denied}` checks the no-column wording.
  3. "the same set in another order" in the reuse case table. The read columns always arrive deduplicated in declared order (plan § Implementation Design, `request.rs`), so production never builds this input. Under a set type, the case restates set equality.
- Fix: In plan.md § Verification, drop the `OpaTable` `[]` case from the `opa_tests.rs` row. Limit the `permission_tests.rs` row to the edit the new message format forces on the existing assertion, without a no-column case. Remove "the same set in another order" from the `statement_state_tests.rs` row.

## Feasibility

#### [HIDDEN_DEPENDENCY] BLOCKER
- Location: plan.md § Verification, Checklist, row "E2E (Lakekeeper, OPA tests)"; Scenario Coverage row for `a_statement_sends_one_token_request_and_one_batch_check_per_new_table`
- Issue: The checklist runs `--test e2e_lakekeeper_test opa`. The D6 regression test the plan extends, `a_statement_sends_one_token_request_and_one_batch_check_per_new_table`, lives in `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` at the top level, and its path does not contain `opa`, so the planned verification never runs it. The same holds for the Lakekeeper permission tests in that file (`permission_check_grants_decide_each_mapped_users_query`, `permission_check_refuses_a_join_unless_the_user_may_read_both_tables`, `permission_check_refuses_the_same_query_once_a_grant_is_revoked`, and the rest). The change touches their code path: `PermissionGate::authorize`, `ScanCatalog::authorize`, the shared `verdict`, and `StatementCatalog::admit`. `/Users/antoni.reus/code/CLAUDE.md` requires running the affected E2E tests.
- Fix: In plan.md § Checklist, extend the E2E command's filters to `-- --test-threads=1 opa permission_check a_statement_sends_one_token_request_and_one_batch_check_per_new_table`, or name the extra tests in a second row.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: plan.md § Implementation Design, `permission.rs`, bullet "The denial lists each denied table with the columns of its request, or `no column` (D4)"
- Issue: `verdict` serves both policies, and `permission_tests.rs` asserts it for both. The plan does not say whether the Lakekeeper denial also gains a column list. D6 makes Lakekeeper ignore columns, so a Lakekeeper message naming columns or "no column" would be wrong. `access-control/lakekeeper-permission-decisions` § "A denied table refuses the whole query" is not in this plan's deltas.
- Fix: Add to that bullet, or as a direction: "The Lakekeeper denial text is unchanged: only the OPA denial names columns." Keep the Lakekeeper permission E2E tests in the checklist (finding above).

## Requirement Quality

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: spec.md § Scenario "A denial by OPA refuses the whole query", step "the error SHALL name the columns that its `SelectFromColumns` request asked about"
- Issue: The request carries lower-cased names (`secret`), while the plan's read-columns method yields source names (`Secret` for `opa.Denied_Mixed`), and the error names tables by source name today (`opa.Denied_Mixed`). The step does not fix which spelling the error uses, and the plan's E2E over `opa.Denied_Mixed` must assert one.
- Fix: In the spec step, state the spelling, for example "names those columns by their source names, as it names the table". Assert that spelling in the `opa.Denied_Mixed` E2E row.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Scenario Coverage, rows `a_later_pushdown_asks_opa_about_its_whole_column_set` and the proxy-count rows of `an_opa_checked_statement_asks_once_per_new_table`; intent.md D8
- Issue: Both tests tell the chosen rule apart from a rejected one in one pushdown order only. `id, secret` is what the union rule would also name when the `secret` branch is pushed first. 4 POSTs is what subset reuse would also send when the `[id]` branch is pushed first. D8 says the order is not established, so if Exasol always pushes one fixed order, each test can pass under the wrong rule (`specs/testing.md`: "A regression test uses a discriminating fixture").
- Fix: In both rows, run each `UNION ALL` statement with its branches in both textual orders and assert the same order-independent result for each. Keep D8.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Implementation Design, Docs table, `docs/security.md` row; intent.md D10 and D13
- Issue: D10 and D13 each say "document the observed result in `docs/security.md` § Limits". The Docs table lists only the removal of "A denied column refuses the whole table" under § Limits of the OPA check, so the implementer has no entry for either result.
- Fix: Add both items to the `docs/security.md` row: the select list that a virtual schema without `SELECTLIST_PROJECTION` pushes (D10), and that the check decides on the columns Exasol pushes, not those the SQL text names (D13), each with the live result.

#### [REQUIREMENT_CONFLICT] FINDINGS
- Location: `specs/mission.md` Core Capability 8, Access control: "refuses a table that the OPA policy of a Trino deployment denies"
- Issue: After this plan the adapter refuses a query whose read columns of a table OPA denies, and it runs a query on the same table that reads only allowed columns. The mission line describes the table-level check.
- Fix: In plan.md, add a step that updates the mission line to "refuses a query that reads columns of a table that the OPA policy of a Trino deployment denies", or list it for `/speq:record`.

Spec, architecture-delta, and ADR-direction wording, checked as the caller asked: the spec delta, the Constraints block of `architecture.md`, and D7 narrate no history, compare with no earlier version, name no issue number, and name no source path, module, function, or type. The recorded text "stricter than Trino (#751)" is removed by the delta. Outside that scope, non-ADR directions D2 ("#751"), D3 ("as the check does today"), and D5 ("as today") compare with the current state. That is acceptable for `intent.md`, but no recorded artifact should carry those phrases.

## Design Depth

#### [DESIGN_VIOLATION] FINDINGS
- Location: plan.md § Implementation Design, `request.rs` bullet
- Issue: Information hiding. The decision "which columns of one table does this request read, `SELECT *` charging all" already has two owners: `refused_columns.rs` (`ensure_no_refused_column_referenced`) and the join path's `possible_side_column_names` in `joins/rendering.rs`, which D1's "compared as join planning compares it" refers to. The plan adds a third walk in `AdapterRequest` without saying it reuses either one, so the `tableName` comparison and the `WholeRow` rule would live in three places.
- Fix: In the `request.rs` bullet, state that the new method is the owner of the attribution and that `possible_side_column_names` calls it, or is moved into it, so the `tableName` comparison exists once. Leave `refused_columns.rs` unchanged unless the move is free.

No objection to the D7 ADR: it names criterion 2 and § Constraints, the delta has that section, it states its search result, and it supersedes `permission-check-runs-on-the-parsed-request-before-planning`, whose "every table ... that the statement has not admitted yet" it changes. No objection to the architecture delta: BASE `7d98e6d0` matches `git hash-object specs/architecture.md`, the CHANGED Constraints block copies the current section and changes only the statement-state line, and § External Dependencies (OPA, "asked with Trino's authorization input") stays accurate. No ADR conflict: `statement-state` process-static state still holds, now with column sets of permission-checked tables. The `Admission` type in the gate and the pure needs-check function in the statement state keep the policy decision and the cache rule in one owner each.
