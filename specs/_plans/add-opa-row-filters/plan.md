# Plan: add-opa-row-filters

## Summary

Under `permission_check = 'OPA_TRINO'`, the adapter asks OPA for each table's Trino row filters through the new CONNECTION field `opa_row_filters_uri`, parses each filter into a typed expression, and applies it in every scan of the table. A user then sees only the rows the policy keeps, and a filter outside the basic subset refuses the query (#752).

## Context

- Trino OPA deployments limit the rows a user sees through a row-filter decision that returns Trino SQL expressions. Without it, a user who may read a table sees every row.
- The CONNECTION field check refuses any unknown field, so `opa_row_filters_uri` is refused today, and no release runs without filters it was configured for (#747).
- Trino 476 with OPA, observed live: `GetRowFilters` is sent before `AccessCatalog`, with the table resource `{catalogName, schemaName, tableName}` and no `columns`. `SelectFromColumns` carries the query's columns plus the filter's columns, so `COUNT(*)` sends `["secret"]` under the filter `secret = 'x'`, and a user denied `secret` is refused with `Cannot select from columns [secret, id]`. Several filters combine with AND. An answer without `result`, or with `"result": null`, filters nothing, and an element with `"identity": null` filters as one without `identity`. An unknown column (`Column 'nope' cannot be resolved`) and `integer = varchar(1)` refuse the query. `SECRET` and `"SECRET"` resolve to `secret`, and `id = 1.0` matches the integer 1.
- With an `identity` override, Trino 476 checks the filter's columns under that identity, not the user's.
- Every pushdown shape reads a table through a scan whose filter one module places, and the scan applies its filter before any partial aggregate, ORDER BY, or LIMIT. The architecture delta (`architecture.md` in this directory) makes the row filter a mandatory scan conjunct and adds the OPA row-filter data flow.
- Out of scope: functions, casts, date and time, `LIKE`, `CASE`, and session functions (#753); subqueries; column masking.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| access-control/opa-row-filters | NEW | `access-control/opa-row-filters/spec.md` |
| access-control/opa-permission-check | CHANGED | `access-control/opa-permission-check/spec.md` |
| access-control/opa-permission-decisions | CHANGED | `access-control/opa-permission-decisions/spec.md` |
| connection/connection-credentials | CHANGED | `connection/connection-credentials/spec.md` |
| export/export-catalog-storage | CHANGED | `export/export-catalog-storage/spec.md` |

## Impact

- New optional CONNECTION field `opa_row_filters_uri`. A CONNECTION that sets it, refused today as an unknown field, is accepted.
- Under `OPA_TRINO` with the field set, each statement sends one `GetRowFilters` request per table it reads, and a row filter's columns join the table's `SelectFromColumns` column set. A policy that denies a user a column that the user's own row filter reads therefore refuses every query of that user over the table, as Trino does.
- A filter outside the basic subset refuses every query over its table until #753 adds the construct. Operators must keep their filters inside the documented subset.
- Filters read a stored empty string or NaN as NULL, as Exasol does, so `region IS NULL` keeps rows that store `''` and Trino would not. `docs/security.md` states this.
- No breaking change: a CONNECTION without the field behaves as before, and with no filter the pushdown SQL is byte-identical.

## Requirements

| Requirement | Details |
|-------------|---------|
| Parser | `sqlparser` becomes a direct `[workspace.dependencies]` entry at the version DataFusion 56 already resolves (0.63.0), used only by vs-expression. Parse with the generic dialect, one expression, then map to `Expr`; any other AST node refuses with the construct's name |
| Docs | `docs/security.md`: the field, the `GetRowFilters` input, the supported expressions, the empty-list rule (`[]`, `null`, and `{}` filter nothing), the Exasol-semantics note, the identity rule, and a deployment probe (query a known filtered table as a known restricted user after install and after every policy change). `docs/catalogs.md`: the field row. `docs/export.md`: the field in the ignored-fields sentence |
| E2E environment | `scripts/opa/lakehouse/row_filters.rego`, served at `/v1/data/lakehouse/rowFilters`, decides filters per Trino user for `lakehouse_authz.opa.filtered` and none for every other table; a second rule there serves an unreadable answer. `common/opa_fixture.rs` seeds the filtered table with rows that each user's filter selects, and grants it |

## Adjacent Code

- **Typed expression:** the row filter parses into vs-expression's existing `Expr` (`Column`, `Literal`, `Compare`, `And`, `Or`, `Not`, `InList`, `Between`, `IsNull`, `IsNotNull`), so both existing renderers serve it, empty-string and NaN rules included. No second expression model.
- **Placement:** `WherePlacement` (`adapter/pushdown/joins/where_placement.rs`) owns where a WHERE conjunct runs, and `ConditionPlacement` (`joins/rendering.rs`, `place_conditions`) owns a join's condition. Generalize `WherePlacement::single_scan` and `of_plan` to AND each fan-out's row filters into that fan-out's scan filter, rendered through its `ScanTranslator`, and never into `wrapper`. A broadcast pair's scan applies its filter as a WHERE after its join (`scan/join_scan.rs`), so only the preserved leg's and an inner pair's row filters go there; the row filter of a left outer pair's NULL-padded broadcast leg is ANDed into the pair's join condition through `ConditionPlacement`, which filters that leg before it NULL-pads and changes no scan wire format. A plain NULL-padded fan-out keeps its row filter in its own scan filter. A row-filter conjunct the scan translator declines refuses the query, because a wrapper placement would run after aggregation.
- **OPA client:** extend `lakehouse-catalog/src/opa.rs` beside `opa_read_decisions`: reuse its `input` builder, `trino_name`, and the `authed_post_json` path for one `GetRowFilters` request per table, and its URL check for `opa_row_filters_uri`. Answer parsing (`result` array, `null`, absent) lives there too.
- **Gate and statement state:** `StatementCatalog::admit` (`adapter/statement_state.rs`) owns the column set that admission stores and compares. For each involved table it first takes the table's parsed row filters from a new per-table `OnceCell` map beside `loaded`, filled on first use through one new catalog-client call beside `authorize` that the OPA gate (`adapter/permission.rs`) answers, then unions the filters' columns into `read_columns` before `needs_check`. So `record_admissions` stores the union, a later identical request compares the same union and sends no decision, and `PermissionGate::authorize` keeps its decision path unchanged. `check_opa_policy_uri` gains a field-name parameter so `opa_row_filters_uri` reuses it. The parsed filters reach planning through the checked request model, not as a permission argument.
- **CONNECTION field:** add `opa_row_filters_uri` to `FIELD_NAMES` in `crates/lakehouse-engine/src/connection.rs`, `PolicyFields`, and `PolicySource::Opa`.

## Dead Code Removal

None. The change extends existing modules and removes no path.

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| The adapter asks OPA for each table's row filters with Trino's input | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_row_filters_are_asked_once_per_table_with_trinos_input` (proxy log: one `GetRowFilters` per table across a self-join and a `UNION ALL`, before `AccessCatalog`; without the field, none) |
| A row filter's columns join the table's SelectFromColumns column set | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `a_row_filters_columns_join_the_select_from_columns_set` |
| Row filters restrict the rows of every pushdown shape | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_row_filters_restrict_every_query_shape` (case table of shapes against the seeded kept rows, plus the no-rows user) |
| Several row filters combine with AND, and an empty list restricts nothing | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_row_filters_combine_with_and_and_an_empty_list_filters_nothing` |
| The supported expressions filter as a WHERE clause does | Integration + Unit | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`; `crates/vs-expression/src/trino_filter_tests.rs` | `supported_row_filter_expressions_filter_as_a_where_clause`; `every_supported_construct_parses_to_its_expression` |
| A row filter the adapter cannot apply refuses the query | Integration + Unit | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`; `crates/vs-expression/src/trino_filter_tests.rs` | `an_unsupported_row_filter_refuses_the_query`; `each_unsupported_construct_is_refused_by_name` |
| A row-filter answer the adapter cannot read refuses the query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `an_unreadable_row_filter_answer_refuses_the_query` (undefined-rule `{}` excluded, non-array `result`, closed proxy) |
| A row filter that names another identity refuses the query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `a_row_filter_for_another_identity_refuses_the_query` |
| Unusable OPA fields are rejected before any request | Integration | `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` | `alter_connection_rotates_the_secret_and_keeps_the_grants` (new rows for `opa_row_filters_uri`) |
| OPA fields without OPA_TRINO have no effect | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_fixture_tables_read_in_full_without_a_permission_check` (payload also sets `opa_row_filters_uri`) |
| The adapter sends Trino's authorization input for reading a table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `a_row_filters_columns_join_the_select_from_columns_set` (the row-filter clause); existing `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table` stays |
| OPA decides every table before the statement first reads it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_every_query_shape` (unchanged; the byte-identity clause now holds only without a filter, which it already uses) |
| Every field a CONNECTION reader reads is known under every catalog kind | Unit | `crates/lakehouse-engine/src/connection_tests.rs` | `every_field_a_reader_reads_is_known` |
| A CONNECTION that sets permission_check is refused before any data is read | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs` | `export_refuses_unwritable_connections_and_column_names` (payload adds `opa_row_filters_uri`) |

Unit tests of pure logic beside these: `crates/lakehouse-catalog/src/opa_tests.rs` (the `GetRowFilters` input and answer parsing), `crates/lakehouse-engine/src/adapter/permission_tests.rs` (the identity rule), `crates/lakehouse-engine/src/adapter/statement_state_tests.rs` (the column-set union in declared order, and a second identical request of the statement asks for no decision), `crates/lakehouse-engine/src/adapter/pushdown/joins/where_placement_tests.rs` (the row filter reaches every scan and never the wrapper, with a declined user conjunct and on a plain NULL-padded fan-out), and the condition-placement tests beside `place_conditions` (a left outer broadcast pair whose NULL-padded leg has a row filter carries it in the pair condition, not the scan filter).

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| access-control/opa-row-filters | `make lakekeeper-up`, then as the row-limited E2E user: `exapump sql "SELECT region, COUNT(*) FROM <vs>.FILTERED GROUP BY region"` | Only the `EU` group, with the seeded EU row count |
| access-control/opa-row-filters | Same user: `curl -s -X POST localhost:<opa port>/v1/data/lakehouse/rowFilters -d '{"input":{"context":{"identity":{"user":"<trino user>","groups":[]}},"action":{"operation":"GetRowFilters","resource":{"table":{"catalogName":"lakehouse_authz","schemaName":"opa","tableName":"filtered"}}}}}'` | `{"result":[{"expression":"region = 'EU'"}]}` |
| access-control/opa-permission-check | `CREATE CONNECTION` with `"opa_row_filters_uri": "ftp://x"` and `OPA_TRINO`, then `CREATE VIRTUAL SCHEMA` | Error naming the CONNECTION and `opa_row_filters_uri` |
| access-control/opa-permission-decisions | As the no-rows user: `exapump sql "SELECT COUNT(*) FROM <vs>.FILTERED"` | `0`, no error |
| connection/connection-credentials | `CREATE VIRTUAL SCHEMA` over a CONNECTION that sets `opa_row_filters_uri` without `permission_check` | Created; queries return every row |
| export/export-catalog-storage | `EXPORT ... INTO SCRIPT LAKEHOUSE_EXPORT` through a CONNECTION with `opa_row_filters_uri` and no `permission_check` | Export succeeds |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace --lib` | 0 failures |
| E2E (affected) | `make lakekeeper-up` then `cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test opa -- --test-threads=1` | 0 failures |
| E2E (affected) | `make e2e-up` then `cargo test --workspace --features lakehouse-e2e/exasol-e2e --test e2e_local -- --test-threads=1 alter_connection_rotates_the_secret_and_keeps_the_grants export_refuses_unwritable_connections_and_column_names` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
