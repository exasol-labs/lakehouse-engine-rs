# Verification Report: refactor-pushdown-virtual-tables

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | Each pushdown request reads every involved table once into a `VirtualTable`. Unit, local E2E, Lakekeeper E2E, and Unity E2E tests pass, the golden SQL fixtures are unchanged, and the pushdown SQL and the OPA denial text match `main` on a live Exasol |
| Code review | 9 findings — 9 fixed |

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
| Unit (`cargo test --workspace --lib`) | 2183 | 2183 | 0 |
| Integration: E2E local (`e2e_local`, plan's filters plus the 7 binary and field-id tests from the plan review) | 78 | 78 | 0 |
| Integration: E2E Lakekeeper (`e2e_lakekeeper_test`, `permission_check opa generic_tables::`) | 34 | 34 | 0 |
| Integration: E2E Unity (`e2e_unity_test`, the 2 named tests) | 2 | 2 | 0 |

Unit tests by crate: lakehouse-engine 1534, lakehouse-catalog 328, vs-expression 250, lakehouse-catalog-write 71.

E2E tests that ran:
- Local: every test under `join::` (which includes `left_join::`), `join_statistics::`, and `statement_reuse::`; `direct_storage::` `partition_column_notes_carry_their_position`, `direct_storage_refused_column_note_records_the_refusal`, `no_route_emits_a_refused_column_the_request_does_not_name`, `every_route_refuses_a_request_that_names_or_emits_a_refused_column`, `pushdown_plans_from_column_notes_without_reading_a_footer`, `source_change_after_refresh_plans_against_the_declaration`, `direct_storage_binary_columns_read_and_filter_as_lowercase_hex`, `binary_as_string_reads_variable_length_binary_columns_as_text`; `scan::` `iceberg_binary_columns_read_and_filter_as_lowercase_hex`, `a_hex_literal_on_a_binary_partition_column_prunes_files_at_plan_time`, `a_join_compares_a_binary_filter_on_the_raw_bytes_on_both_join_paths`, `e2e_renamed_column_resolves_by_field_id`; `refresh::filter_on_rename_swapped_iceberg_columns_prunes_by_declared_field_id`.
- Lakekeeper: every test matching `permission_check`, `opa`, or `generic_tables::`.
- Unity: `unity_parquet_table_is_listed_and_returns_its_rows_and_partition_values`, `unity_unusable_column_mapping_metadata_refuses_only_its_column`.

Golden SQL: `git diff --stat main -- crates/lakehouse-engine/src/adapter/pushdown/testdata/` is empty, and the 23 `dispatch_golden` tests pass.

### Manual Tests

Both builds ran on the same local stack: this branch's `.so` and a `.so` built from `main` (`e4265f5e`) by `make cross-udf-build`, each copied in turn into BucketFS at `default/udf/liblakehouse_engine.so`. The stack has no virtual table pair `ORDERS`/`CUSTOMER`, so the join uses the order/customer pair `EVO_VS.FACT_ORDERS` and `EVO_VS.DIM_CUSTOMER`.

| Test | Result |
|------|--------|
| `EXPLAIN VIRTUAL SELECT o.O_ORDERKEY, c.C_NAME FROM EVO_VS.FACT_ORDERS o JOIN EVO_VS.DIM_CUSTOMER c ON o.O_CUSTKEY = c.C_CUSTKEY WHERE o.O_ORDERKEY < 100` | ✓ byte-identical between `main` and the branch |
| `EXPLAIN VIRTUAL SELECT COUNT(*) FROM EVO_VS.FACT_ORDERS WHERE O_ORDERKEY < 100`, 5 runs per build | ✓ both builds return the same two outputs, in the same 4:1 split; the two differ only in the order of two equal-size data files within a shard's file list |
| As `LK_OPA_READER`, `SELECT a.ID, b.NAME FROM LK_OPA_CHECKED.ALLOWED a JOIN LK_OPA_CHECKED.DENIED b ON a.ID = b.ID` (`permission_check = 'OPA_TRINO'`) | ✓ byte-identical error between `main` and the branch, naming only `opa.denied` |

## Tool Evidence

### Linter

```
cargo clippy --workspace --all-targets --all-features -- -D warnings
    Checking lakehouse-engine v0.63.0
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 5.30s
```

### Formatter

```
make fmt-check: exit 0, no changes
```

### Build

```
make cross-udf-build
✓ 4 UDF(s) validated in 'target/release/liblakehouse_engine.so'
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| vs-adapter | column-source-notes | Pushdown takes the declared schema from the column notes for every kind | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `pushdown_plans_from_column_notes_without_reading_a_footer` | Pass |
| vs-adapter | column-source-notes | A partition column's note carries its position among the partition columns | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs`, `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `partition_column_notes_carry_their_position`, `unity_parquet_table_is_listed_and_returns_its_rows_and_partition_values` | Pass |
| vs-adapter | column-source-notes | A refused column's note records its refusal and the column stays declared | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `direct_storage_refused_column_note_records_the_refusal` | Pass |
| vs-adapter | column-source-notes | A request that reads no column never emits a refused column | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `no_route_emits_a_refused_column_the_request_does_not_name`, `every_route_refuses_a_request_that_names_or_emits_a_refused_column` | Pass |
| vs-adapter | column-source-notes | A column without a readable note fails the pushdown naming the fix | `crates/lakehouse-engine/src/adapter/column_notes_tests.rs` | `missing_or_unreadable_note_names_table_column_and_refresh`, `a_table_is_refused_as_a_whole_only_when_every_column_is_refused`, `a_refused_partition_column_fails_the_parse_naming_the_column_and_its_reason`, `partition_columns_are_ordered_by_their_recorded_position_not_by_column_order` | Pass |
| vs-adapter | column-source-notes | A source change after the last REFRESH plans against the declaration | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `source_change_after_refresh_plans_against_the_declaration` | Pass |
| file-planning | pushdown-planning-file-resolution | Pushdown derives the scanned Iceberg table from the involved virtual table | `crates/lakehouse-engine/src/adapter/adapter_tests.rs` | `pushdown_without_an_identifier_note_fails_naming_refresh`, `pushdown_known_involved_table_resolves_identifier` | Pass |
| pushdown-joins | (identifier notes) | Each join leg resolves its catalog identifier from its own identifier note | `crates/lakehouse-engine/src/adapter/pushdown/joins/planning_tests.rs` | `each_leg_reads_its_identifier_from_its_own_involved_table`, `a_leg_without_an_identifier_note_is_err` | Pass |
| access-control | opa-permission-check | The adapter sends Trino's authorization input for reading a table | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`, `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table`, `opa_check_sends_the_configured_trino_catalog_name`, `opa_is_asked_about_every_column_by_its_source_name` | Pass |
| access-control | opa-permission-check | OPA decides every table before the statement first reads it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_every_query_shape`, `an_opa_checked_statement_asks_once_per_new_table` | Pass |
| access-control | opa-permission-check | A denial by OPA refuses the whole query | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `the_opa_policy_decides_each_fixture_tables_query`, `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog` | Pass |
| access-control | opa-permission-check | OPA decides Iceberg and generic tables under the Lakekeeper kind | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind` | Pass |
| access-control | lakekeeper-permission-decisions | One batch-check per pushdown decides every table that no earlier pushdown of the statement checked | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs`, `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `permission_check_decides_every_single_table_shape`, `permission_check_covers_generic_tables` | Pass |
| access-control | lakekeeper-permission-decisions | A denied table refuses the whole query | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `permission_check_refuses_a_join_unless_the_user_may_read_both_tables`, `permission_check_refuses_the_same_query_once_a_grant_is_revoked` | Pass |
| pushdown-joins | (all) | Broadcast, N-scan, outer joins, statistics | `crates/lakehouse-e2e/tests/e2e_local/join.rs`, `left_join.rs`, `join_statistics.rs` | every test in the three modules (55) | Pass |
| (all) | (generated SQL) | Generated SQL of every shape | `crates/lakehouse-engine/src/adapter/pushdown/dispatch_golden_tests.rs` | every golden fixture (23), no fixture file changed | Pass |

## Notes

Deviations from `plan.md`:
- `DeclaredSchema::of` and `DeclaredSchema::checked` stay in `column_notes`, which owns the note format, as the plan review's DESIGN_VIOLATION fix asks. The four declared-schema tests stay in `column_notes_tests.rs` with their names and expected values, not in `virtual_table_tests.rs`.
- `VirtualTableBuilder`'s column steps take the Exasol type (`.declared(name, type, field)`, `.refused(name, type, reason)`, `.partition(name, type, position)`, `.columns_refusing(..)`). There is no `.binary` step, because `.declared` with a binary field covers it. `without_note` was not added, because no test needed it.
- `VirtualTableBuilder::build_unchecked` builds a type-map fixture whose every column is refused, which `VirtualTable::read` refuses.
- `a_column_type_resolves_unicode_folded_list_and_misses_ascii_folded_list` (`pushdown/support_tests.rs`) is now `a_column_type_resolves_the_unicode_folded_name`. Its ASCII-folded-key input cannot be built once the type map keys each column by its folded Exasol name. The Unicode fold stays pinned by a column named `Straße`, which an ASCII fold would key as `STRAßE`.
- `the_entry_is_chosen_by_name_not_by_position` moved from `table_identity_tests.rs` to `pushdown/request_tests.rs`, because `AdapterRequest::involved_table` does the lookup now.
- `a_leg_without_an_identifier_note_is_err` and `pushdown_without_an_identifier_note_fails_naming_refresh` now fail in `AdapterRequest::parse` with the same text. `a_leaf_that_names_no_involved_table_is_err` covers `detect_join`'s own miss branch.
- `pushdown_over` in the test support writes the given catalog identifier into the first table's identifier note, because `handle_pushdown` now takes the identifier from the note.

The E2E suites ran with the checkout's stack slot exported, because `make test-e2e*` takes no test-name filter. The two Lakekeeper tests that build the proxied virtual schema first failed on an OAuth2 token request through the forward proxy, because a later `make e2e-up` had replaced the Lakekeeper overlay's proxy. After `make lakekeeper-up` re-applied the overlay, the whole Lakekeeper selection passed in one run.

The single-table `PUSHDOWN_SQL` lists two equal-size data files of `EVO_VS.FACT_ORDERS` in either order, from run to run, on `main` and on the branch alike.
