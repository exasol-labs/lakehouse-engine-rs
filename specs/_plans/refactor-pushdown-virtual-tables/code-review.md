# Code Review Findings: refactor-pushdown-virtual-tables

## Summary
- Files reviewed: 38
- Total findings: 9

Evidence: `cargo test --workspace --lib` exits 0 (lakehouse-engine 1533 passed, 0 failed). `make lint` exits 0. `git diff --stat main -- crates/lakehouse-engine/src/adapter/pushdown/testdata/` is empty, so no golden fixture changed.

The production refactor matches the plan's call-site table. `ColumnTypes::of`, `distinct_counts`, `ensure_columns_declared`, `detect_join`, the permission gate, and `StatementCatalog::admit` keep their results: the resolved scan's `logical_schema` is the declared readable fields, so `distinct_counts` over the declarations asks the same fields as before.

The known deviations:
- (1) is sound. Keeping `DeclaredSchema::of` in `column_notes` follows the plan-review fix, but that fix also put the scannability check inside the constructor. See the `column_notes.rs` finding.
- (2), (3), and (5) are acceptable.
- (4) is justified for the exact input it removed, but the guarded property can still be pinned. See the `support_tests.rs` finding.

## Findings

### crates/lakehouse-engine/src/adapter/column_notes.rs

#### [INFORMATION_LEAK] Every caller re-composes the declared-schema construction and its scannability check
- Location: `DeclaredSchema::of` (line 90), `DeclaredSchema::ensure_scannable` (line 121); callers `crates/lakehouse-engine/src/adapter/virtual_table.rs` line 58 and `crates/lakehouse-engine/src/adapter/column_notes_tests.rs` lines 10-11
- Issue: `ensure_scannable` changed from private to `pub` so that callers can run it after `of`. The rule "a declared schema is scannable" now lives in each caller: `VirtualTable::read` calls `read.declared_schema().ensure_scannable()?`, and the `column_notes_tests.rs` helper repeats `DeclaredSchema::of(..)` followed by `declared.ensure_scannable()?`. The plan-review DESIGN_VIOLATION fix asked for one `column_notes` constructor that runs `ensure_scannable` itself.
- Fix: In `column_notes.rs`, add `pub fn checked<'d>(table: &str, declarations: impl IntoIterator<Item = &'d ColumnDeclaration>) -> Result<Self, UdfError>`. Its body is `let declared = Self::of(table, declarations); declared.ensure_scannable()?; Ok(declared)`. Make `ensure_scannable` private again (`fn`). In `VirtualTable::read`, replace `read.declared_schema().ensure_scannable()?;` with `DeclaredSchema::checked(&read.name, read.columns.iter().map(|column| &column.source))?;`. In the `declared_schema` helper of `column_notes_tests.rs`, replace the two lines `let declared = DeclaredSchema::of("SALES", &declarations); declared.ensure_scannable()?; Ok(declared)` with `DeclaredSchema::checked("SALES", &declarations)`.

### crates/lakehouse-engine/src/adapter/pushdown/scan_resolution.rs

#### [STALE_COMMENT] The resolve doc gives a reason that no longer holds
- Location: `TableScanResolver::resolve` doc, lines 26-27
- Issue: "built here because only this point has both the request types and the binary layouts" is false after the change: `ColumnTypes::of(table, ..)` reads both from the `VirtualTable`, which every caller holds.
- Fix: Replace the doc comment with `/// Returns the table's per-column type map beside the scan.`

### crates/lakehouse-engine/src/adapter/pushdown/joins/planning.rs

#### [UNTESTED_ERROR_PATH] No test covers a join leaf that names no involved table
- Location: `detect_join`, lines 101-103 (`.ok_or_else(|| no_identifier_note(&table_name))?`)
- Issue: `a_leg_without_an_identifier_note_is_err` (`planning_tests.rs`) now fails in `AdapterRequest::parse`, so it no longer reaches `detect_join`. No other test reaches the miss branch. Intent D5 pins its error text.
- Fix: In `crates/lakehouse-engine/src/adapter/pushdown/joins/planning_tests.rs`, add `#[test] fn a_leaf_that_names_no_involved_table_is_err()`. It builds `let mut request = three_table_join_request();`, removes the LINEITEM entry with `request["involvedTables"].as_array_mut().unwrap().retain(|table| table["name"] != "LINEITEM");`, calls `detect_join(&adapter_request(&request), &parsed_pushdown(&request))`, takes the `expect_err("a leaf without an involved table must be Err, not a decline")`, and asserts that its `to_string()` contains `"LINEITEM"` and `"ALTER VIRTUAL SCHEMA ... REFRESH"`.

### crates/lakehouse-engine/src/adapter/pushdown/support_tests.rs

#### [WEAKENED_REGRESSION_GUARD] The type map's Unicode fold is no longer pinned
- Location: `a_column_type_resolves_the_unicode_folded_name`, lines 1904-1915
- Issue: The removed assertion pinned that the type-map key uses the Unicode fold, not the ASCII fold. The remaining input `STRASSE` is identical under both folds, so replacing `column.name.to_uppercase()` in `ColumnTypes::of` with `to_ascii_uppercase()` passes every test. The same property can still be built: a column whose Exasol name is `Straße` gets the key `STRASSE` under the Unicode fold and `STRAßE` under the ASCII fold (`specs/testing.md` § Regression guards: no assertion is deleted to fit a change).
- Fix: In that test, add `let mixed_case = [("Straße".to_string(), ExasolType::WIDEST_VARCHAR)];` and the assertion `assert_eq!(column_types(&mixed_case).column_type(column), Some(ExasolType::WIDEST_VARCHAR), "the type map keys `Straße` by its Unicode fold `STRASSE`, which an ASCII fold would miss");`.

### crates/lakehouse-engine/src/adapter/virtual_table_test_support_tests.rs

#### [DUPLICATED_TEST_SETUP] Three copies of "read one involved table as the request model reads it"
- Location: `VirtualTableBuilder::build` (lines 152-162); `read` in `crates/lakehouse-engine/src/adapter/virtual_table_tests.rs` (lines 7-19); the tail of `read_with_notes` in `crates/lakehouse-engine/src/adapter/pushdown/test_support_tests.rs` (lines 1161-1172)
- Issue: Each one wraps one `involvedTables` entry in `{"involvedTables": [..], "pushdownRequest": {"selectListDataTypes": []}}`, runs `parse_request`, takes the first table, and calls `VirtualTable::read`. The change writes all three copies (`specs/testing.md` § Test code: the change that writes the second copy extracts it).
- Fix: In `virtual_table_test_support_tests.rs`, add `/// The involved table \`involved\` as the request model reads it.` followed by `pub(crate) fn read_involved(involved: Json) -> Result<VirtualTable, UdfError>`, holding the wrap, `parse_request(&request)?`, `.involved_tables.remove(0)`, and `VirtualTable::read`. Make `build` return `read_involved(self.involved_json()).unwrap_or_else(|error| panic!("{error:?}"))`. Delete `read` from `virtual_table_tests.rs` and call `read_involved` there. End `read_with_notes` with `read_involved(involved)`.

#### [STRUCT_LITERAL_IN_TEST] Field and declaration literals duplicate existing support helpers
- Location: `default_declaration` (lines 32-42) and `declaring` (lines 44-50); `note_of` in `crates/lakehouse-engine/src/adapter/pushdown/test_support_tests.rs` (lines 667-674)
- Issue: `default_declaration` spells out a `LogicalField` literal identical to `nullable_field(&name.to_lowercase(), "utf8")` (`pushdown/test_support_tests.rs` line 1111). `note_of` spells out the same `ColumnDeclaration` literal that `declaring` already builds.
- Fix: In `virtual_table_test_support_tests.rs`, make `default_declaration` return `declaring(nullable_field(&name.to_lowercase(), "utf8"))`, importing `crate::adapter::pushdown::test_support::nullable_field`, and make `declaring` `pub(crate)`. In `pushdown/test_support_tests.rs`, delete `note_of`. Make `declared_note` return `(column.to_string(), declaring(field).encode())`, and make `refused_note` return `(column.to_string(), ColumnDeclaration { refused: Some(refusal.reason.clone()), ..declaring(nullable_field(&refusal.column_name, "utf8")) }.encode())`.

### crates/lakehouse-engine/src/adapter/pushdown/joins/sql_builders_tests.rs

#### [DUPLICATED_TEST_SETUP] Two copies of the "refuse the named columns" fold
- Location: `the_wrapper_fan_out_emits_the_first_column_the_reader_does_not_refuse` (lines 1946-1955); the `table` closure in `crates/lakehouse-engine/src/adapter/pushdown/joins/rendering_tests.rs` (the fold over `columns` that calls `.refused` or `.column`)
- Issue: Both folds over `(name, type)` pairs call `.refused(column, exa_type, reason)` when `refused` contains the name and `.column(column, exa_type)` otherwise. They replaced the one shared `refusing_column_types`, so the change writes a second copy of a setup block, and each test body carries an `if` that is not its behavior.
- Fix: In `crates/lakehouse-engine/src/adapter/virtual_table_test_support_tests.rs`, add `/// [\`Self::columns\`], each column that \`refused\` names refused for \`reason\`.` followed by `pub(crate) fn columns_refusing<N: AsRef<str>>(self, columns: &[(N, ExasolType)], refused: &[&str], reason: &str) -> Self`, holding that fold. Replace the fold in `sql_builders_tests.rs` with `virtual_table("T").columns_refusing(&all_cols, &refused, "geometry is not read").column_types()`. Replace the fold in the `rendering_tests.rs` closure with `virtual_table(name).columns_refusing(columns, refused, REFUSAL_REASON).column_types()`.

### crates/lakehouse-engine/src/adapter/table_identity_tests.rs

#### [TEST_WITH_WRONG_CODE] The by-name lookup test no longer tests table_identity
- Location: `the_entry_is_chosen_by_name_not_by_position`, lines 72-91
- Issue: `read_identifier` now takes one `&InvolvedTable` and does no lookup. The test calls `AdapterRequest::involved_table`, which lives in `pushdown/request.rs` (`specs/testing.md` § Regression guards: tests go with the code they test).
- Fix: Move the test unchanged into `crates/lakehouse-engine/src/adapter/pushdown/request_tests.rs`, with the `request_involving` JSON built inline or through `test_support::adapter_request`. Delete it from `table_identity_tests.rs`, together with its `use crate::adapter::pushdown::AdapterRequest;` import and `request_involving` if `involving` no longer needs a separate function.

### crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs

#### [STALE_NAME] A parameter named for the removed notes type
- Location: `resolve_metadata_file`, line 1206 (`table_notes: &VirtualTable`) and line 1217
- Issue: The parameter now holds a `VirtualTable`, not notes. Its name refers to the deleted `TableNotes`.
- Fix: Rename `table_notes` to `virtual_table` in `resolve_metadata_file`'s signature and in its use at line 1217. The name `table` is taken by the `&CatalogTable` parameter.
