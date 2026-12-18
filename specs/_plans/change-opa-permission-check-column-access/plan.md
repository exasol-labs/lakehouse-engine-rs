# Plan: change-opa-permission-check-column-access

## Summary

The OPA permission check asks Trino's `SelectFromColumns` question with only the columns a pushdown request reads from each table, so a query that never reads a denied column runs (#751). Within one statement the adapter remembers each column set OPA allowed per table, and reuses a decision only for the identical set.

## Context

- The OPA check sends every declared column of a table, so a policy that denies one column refuses every query over the table. The spec and `docs/security.md` call this stricter than Trino.
- Trino records an empty column set for every table reference and adds each referenced column to it (`StatementAnalyzer.java` line 2280 calls `Analysis.addEmptyColumnReferencesForTable`). It then calls `checkCanSelectFromColumns` once per table with that set (`Analyzer.java` lines 103 to 109), on trinodb/trino master.
- Trino's OPA plugin serializes the set as `columns` and omits only a null field (`TrinoTable`, `@JsonInclude(NON_NULL)`), so a query that reads no column of a table sends `"columns": []`. `OpaBatchAccessControl` does not override `checkCanSelectFromColumns`.
- Trino's denial names the requested columns, not the denied ones: `Cannot select from columns %s in table or view %s` (`AccessDeniedException.denySelectColumns`).
- The parsed pushdown request gives every `column` node its `tableName` and `tableAlias` (`vs-expression` `Column`), and `Expr::columns` walks any clause. `PushdownRequest::expressions(&Clause::ALL)` covers the select list, join conditions, filter, `GROUP BY`, `HAVING`, and `ORDER BY`. An absent select list is `OutputContract::WholeRow`.
- `AdapterRequest` reads each involved table once into a `VirtualTable`: its Exasol name, its catalog identifier, and its columns in declared order, each with its Exasol name, type, and `ColumnDeclaration` (`virtual_table.rs`). `VirtualTable::column` finds a column by its upper-cased Exasol name.
- `StatementCatalog` keeps the statement's admitted tables as a set of names (`statement_state.rs`). It asks only about tables not in that set, and `loaded_table` refuses a table outside it. `ScanCatalog::authorize` and `PermissionGate::authorize` take `&[&VirtualTable]`, and the OPA branch sends `VirtualTable::source_column_names`, every column.
- The statement state now keeps allowed columns per table: see the architecture delta, `architecture.md` in this plan.
- Out of scope, per #751: row filters (#752) and column masking.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| access-control/opa-permission-check | CHANGED | `access-control/opa-permission-check/spec.md` |

## Impact

- A query that reads only allowed columns of a table now runs where it was refused before. `COUNT(*)` and `SELECT 1` run on a table whose policy denies any column, as in Trino.
- The denial error names, for each denied table, the columns its `SelectFromColumns` request asked about, and drops the sentence "One denied column denies the whole table". A client that matches on that sentence breaks.
- A statement whose pushdowns read different columns of one table sends more OPA requests than before: one more `AccessCatalog` and `SelectFromColumns` pair per pushdown that reads a column set of a table that no earlier pushdown was allowed.
- The Lakekeeper permission check is unchanged.

## Implementation Design

- **`crates/lakehouse-engine/src/adapter/pushdown/request.rs`**: `AdapterRequest` gains one method that returns the source names of the columns the request reads from one `VirtualTable`. It walks the table's columns in declared order and keeps each one that `OutputContract::WholeRow` covers, or that a column node of `expressions(&Clause::ALL)` names and that belongs to the table (D1). Iterating the table's columns gives the declared order and drops duplicates. The source name is the column's `ColumnDeclaration` field name. The method is pure, and it is the one owner of which columns of a table a request reads: `ensure_no_refused_column_referenced` (`refused_columns.rs`) and the join's refusal check call it in place of their own walks over `expressions(&Clause::ALL)`, so the `tableName` comparison exists once. Their refusal errors and every golden SQL fixture stay unchanged.
- **`crates/lakehouse-engine/src/adapter/permission.rs`**:
  - A new `Admission` names what one check admitted of a table: the whole table, or the column set it asked about. The gate owns it, because only the policy knows which one it decides.
  - `PermissionGate::authorize` takes each `VirtualTable` with the source names of the columns to ask about, and returns one `Admission` per table: the whole table for Lakekeeper (D6), which ignores the columns, and the asked columns for OPA.
  - The denial lists each denied table with the columns of its request, or `no column` (D4), and drops the whole-table sentence.
- **`crates/lakehouse-engine/src/adapter/pushdown/scan_catalog.rs`**: `ScanCatalog::authorize` takes the same pairs and returns the gate's admissions unchanged. The default for a kind without a check still admits nothing.
- **`crates/lakehouse-engine/src/adapter/statement_state.rs`**:
  - `admitted` becomes a map from source table name to what the statement admitted: the whole table, or the set of column sets OPA allowed.
  - One pure function returns whether a table needs a check, from its entry and its read columns: no for a whole-table entry or a column set already allowed, yes otherwise, `[]` included. `admit` asks about every read column of each table that needs a check, one entry per distinct source table, and adds each returned admission to the map.
  - `loaded_table` still refuses a table with no entry. `admit` runs before planning and fails on any denial, so an entry means the request's columns were allowed.
- **`crates/lakehouse-catalog/src/opa.rs`**: no behavior change. The doc comment of `opa_read_decisions` stops saying "every column".
- **`scripts/opa/lakehouse/policy.rego`**: unchanged. Its rule denies `SelectFromColumns` only when `columns` holds `secret`, so the fixture already discriminates.
- **Docs**:

  | File | Change |
  |------|--------|
  | `docs/security.md` | § What OPA is asked: the read columns, `[]` for `COUNT(*)`, `SELECT *`, and the per-statement reuse of an identical column set. New example error. § Limits of the OPA check: drop "A denied column refuses the whole table". Line 195, "does not provide row-level or column-level authorization": the OPA check decides on the columns a query reads, and still masks and filters nothing. § Limits of the OPA check, two lines: the observed result of `SELECT id` on a virtual schema whose `EXCLUDED_CAPABILITIES` withdraws `SELECTLIST_PROJECTION` (D10), and that the check sees only the columns Exasol pushes, with the observed result for a subquery column the outer query drops (D13) |
  | `specs/mission.md` | Core Capability 8, "Access control": the adapter refuses a query that reads a column the OPA policy of a Trino deployment denies |

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Function | `crates/lakehouse-engine/src/adapter/virtual_table.rs` `VirtualTable::source_column_names` | The OPA check no longer sends every column. The request's read columns replace it |
| Test | `crates/lakehouse-engine/src/adapter/permission_tests.rs` `opa_is_asked_about_every_column_by_its_source_name` | Tests the removed function. Its cases, a refused column and the non-ASCII source name `Straße` under `STRASSE`, move to the read-columns unit test |
| Function | `crates/lakehouse-engine/src/adapter/pushdown/joins/rendering.rs` `possible_side_column_names` | The read-columns method replaces its walk |
| Code | `crates/lakehouse-engine/src/adapter/pushdown/refused_columns.rs`, the walk in `ensure_no_refused_column_referenced` and its `WholeRow` branch | The read-columns method replaces them |
| Assertion | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` `assert_refused_for`, the part "One denied column denies the whole table…" | The sentence leaves the error |
| Test case | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` `the_opa_policy_decides_each_fixture_tables_query`, the row `(["id", "name"], OPA_DENIED_COLUMN)` expecting a refusal | That query now returns rows |

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| The adapter sends Trino's authorization input for reading a table | Unit | `crates/lakehouse-engine/src/adapter/pushdown/request_tests.rs` (one case table of what no fixture can reach: a refused column, and the source name `Straße` of the Exasol column `STRASSE`) | `the_read_columns_of_a_table_are_the_columns_its_clauses_reference` |
| The adapter sends Trino's authorization input for reading a table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the mixed-case table, whose refusal now names the column `secret` in lower case, not `Secret`; and the configured catalog name, unchanged) | `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table`, `opa_check_sends_the_configured_trino_catalog_name` |
| OPA decides the columns that a query reads | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (`opa.denied_column` and `opa.Denied_Mixed`: allowed rows for `SELECT id, name, amount`, `COUNT(*)` = 4, and `SELECT 1`; a refusal naming `secret` for the select list, `WHERE secret IS NULL`, `GROUP BY secret`, `ORDER BY secret LIMIT 2`, `MAX(secret)`, a join `ON a.name = b.secret` with `opa.allowed`, and `SELECT *`; each allowed query also compared with the unchecked virtual schema's rows; for each clause case, `EXPLAIN VIRTUAL` on the unchecked virtual schema shows the clause in the pushdown SQL, so the refusal is not only the select-list path; refusal cases with an exact column list in the error: `SELECT name FROM t GROUP BY name HAVING MAX(secret) IS NULL` with the `HAVING` pushed, a self-join whose second alias alone reads `secret`, and a query that names `secret` before `id` and twice, which names `id, secret`) | `opa_check_decides_the_columns_a_query_reads` |
| OPA decides every table before the statement first reads it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the existing shapes plus `SELECT COUNT(*) FROM {denied}`, which `READER` is refused with the error that states the request asked about no column) | `opa_check_decides_every_query_shape` |
| OPA decides the columns that a query reads (a denied table's `COUNT(*)`) | Integration | same row as above | `opa_check_decides_every_query_shape` |
| OPA decides every table before the statement first reads it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (proxy log: the existing rows, where two branches that read `[id]` send 2 OPA POSTs in all, plus branches over `opa.allowed` that read `[id]` and `[id, name]`, run once in each branch order, each run expecting 4 OPA POSTs; subset reuse sends 2 in the run whose first pushdown reads `[id, name]`, and whole-table admission 2 in both) | `an_opa_checked_statement_asks_once_per_new_table` |
| A later pushdown reuses a decision only for the same column set | Unit | `crates/lakehouse-engine/src/adapter/statement_state_tests.rs` (case table: no entry with `[]` and with columns, the same set, a subset, a superset, an overlap, a whole-table entry) | `a_pushdown_reuses_only_an_identical_allowed_column_set` |
| A later pushdown reuses a decision only for the same column set | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (`SELECT name FROM opa.denied_column WHERE id <= 1 UNION ALL SELECT secret FROM opa.denied_column WHERE id > 2` run once in each branch order, each run refused naming exactly `id, secret`; asking only about new columns names only `secret` in the run whose first pushdown reads `[id, name]`) | `a_later_pushdown_asks_opa_about_its_whole_column_set` |
| A later pushdown reuses a decision only for the same column set | Integration | same proxy-count rows as above | `an_opa_checked_statement_asks_once_per_new_table` |
| A denial by OPA refuses the whole query | Unit | `crates/lakehouse-engine/src/adapter/permission_tests.rs` (the existing denial test, now with the columns per table, and a Lakekeeper denial that names no column, D14) | `a_denial_names_the_user_the_principal_and_each_denied_table_once` |
| A denial by OPA refuses the whole query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (`assert_refused_for` checks the columns named per table) | `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog` |
| One batch-check per pushdown decides every table that no earlier pushdown of the statement checked (`access-control/lakekeeper-permission-decisions`, unchanged; regression for D6) | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` (add a statement whose `UNION ALL` branches read different columns of one table, expecting one batch-check in the proxy log) | `a_statement_sends_one_token_request_and_one_batch_check_per_new_table` |
| The OPA policy decides a live Exasol user's query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the `["id", "name"]` row over `opa.denied_column` now returns the seeded rows; `["id", "secret"]` is still refused) | `the_opa_policy_decides_each_fixture_tables_query` |

### Manual Testing

Run on the Lakekeeper stack (`make lakekeeper-up`) with `exapump sql`, on a virtual schema over the namespace `opa` whose CONNECTION sets `"permission_check": "OPA_TRINO"` and `"opa_policy_uri": "http://opa:8181/v1/data/lakehouse/allow"`, as the user `LK_OPA_READER`, whose principal holds `select` on `opa.denied_column`.

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| access-control/opa-permission-check | `SELECT id, name FROM <vs>.DENIED_COLUMN ORDER BY id` | 4 rows |
| access-control/opa-permission-check | `SELECT COUNT(*) FROM <vs>.DENIED_COLUMN` | `4` |
| access-control/opa-permission-check | `SELECT id FROM <vs>.DENIED_COLUMN WHERE secret IS NULL` | Fails. The error names `LK_OPA_READER`, `lk.opa_reader@lakehouse.test`, `opa.denied_column`, and the columns `id` and `secret` |
| access-control/opa-permission-check | `SELECT * FROM <vs>.DENIED_COLUMN` | Fails with the same error, naming all four columns |

### Checklist

Only the E2E tests that this change affects run, not the full suites.

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Unit tests | `cargo test --workspace --lib` | 0 failures |
| E2E (Lakekeeper, OPA tests) | `make lakekeeper-up && cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test opa -- --test-threads=1` | 0 failures |
| E2E (Lakekeeper permission check, which shares the gate, `admit`, and the denial text) | `cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test permission_check -- --test-threads=1` | 0 failures |
| E2E (Lakekeeper statement cache, D6 regression) | `cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test a_statement_sends_one_token_request_and_one_batch_check_per_new_table -- --test-threads=1` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
