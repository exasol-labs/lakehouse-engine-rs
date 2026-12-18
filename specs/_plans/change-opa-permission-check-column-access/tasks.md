# Tasks: change-opa-permission-check-column-access

- [x] 1. `AdapterRequest` returns the source names of the columns a request reads from one table (unit test `the_read_columns_of_a_table_are_the_columns_its_clauses_reference`)
- [x] 2. The single-table and join refusal checks call the read-columns method; remove `possible_side_column_names` and the `WholeRow` branch of `ensure_no_refused_column_referenced`
- [x] 3. `PermissionGate::authorize` takes each table with its read columns and returns one `Admission` per table; OPA sends the read columns; the OPA denial names each denied table's columns or `no column`; the Lakekeeper denial is unchanged (unit test `a_denial_names_the_user_the_principal_and_each_denied_table_once`)
- [x] 4. `ScanCatalog::authorize` takes the same pairs and returns the gate's admissions
- [x] 5. `StatementCatalog` keeps admissions per table and reuses a decision only for an identical column set (unit test `a_pushdown_reuses_only_an_identical_allowed_column_set`)
- [x] 6. Dead code: `VirtualTable::source_column_names` and `opa_is_asked_about_every_column_by_its_source_name`; the `opa_read_decisions` doc comment stops saying "every column"
- [x] 7. E2E: `assert_refused` takes the column list per denied table; drop the whole-table sentence; `the_opa_policy_decides_each_fixture_tables_query` returns rows for `["id", "name"]`; mixed-case table names `secret`
- [x] 8. E2E: `opa_check_decides_the_columns_a_query_reads`, `COUNT(*)` of a denied table in `opa_check_decides_every_query_shape`
- [x] 9. E2E: `a_later_pushdown_asks_opa_about_its_whole_column_set` and the new proxy-count rows of `an_opa_checked_statement_asks_once_per_new_table`, each statement in both branch orders
- [x] 10. E2E: D6 regression row in `a_statement_sends_one_token_request_and_one_batch_check_per_new_table`
- [x] 11. Live checks D10 (`EXCLUDED_CAPABILITIES` without `SELECTLIST_PROJECTION`) and D13 (subquery column the outer query drops)
- [x] 12. Docs: `docs/security.md` and `specs/mission.md` Core Capability 8
- [x] 13. Verification: build, unit tests, affected E2E, lint, format, manual tests
