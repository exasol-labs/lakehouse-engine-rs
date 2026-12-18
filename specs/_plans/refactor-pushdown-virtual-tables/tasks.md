# Tasks: refactor-pushdown-virtual-tables

- [x] 1. `column_notes`: `ColumnDeclaration::read` (one note, the unreadable-note error), `DeclaredSchema::of` (readable and refused split, partition order) and `ensure_scannable` as the one declared-schema owner; remove `TableNotes`. Existing `column_notes_tests.rs` tests keep their names and expected values (plan § Module ownership, plan-review DESIGN_VIOLATION fix)
- [x] 2. `table_identity`: `read_identifier(&InvolvedTable)` and the shared "no readable identifier note" error for a name that matches no involved table (intent D5)
- [x] 3. `virtual_table`: `VirtualTable`, `VirtualColumn`, `read`, `declared_schema`, `source_column_names`, `column`, with unit tests
- [x] 4. `AdapterRequest::parse` reads every involved table into a `VirtualTable`; `involved_tables()` and `involved_table(name)` return them
- [x] 5. Single-table path: remove `resolve_pushdown_identifier`; `handle_pushdown` takes `&VirtualTable`; `ensure_columns_declared` takes `&[&VirtualTable]`
- [x] 6. Permission: `StatementCatalog::admit`, `ScanCatalog::authorize`, and `PermissionGate::authorize` take `&VirtualTable`s; remove `source_columns`
- [x] 7. `ColumnTypes::of(&VirtualTable, binary_as_string)`, `TableScanResolver::resolve(&VirtualTable, filter)` and `distinct_counts` over the table's declarations; remove `InvolvedColumns` and `involved_columns`
- [x] 8. Joins: `JoinLeaf`, `DetectedJoin`, `JoinShape`, and `ResolvedJoinSide` borrow the `VirtualTable`; `resolve_one_join_side` takes it; remove `planning::involved_table`
- [x] 9. Test support: `VirtualTableBuilder`, request builder writing column notes, `ParsedFixture`, `without_identifier_note`, `declared_note` and `refused_note`; remove the replaced helpers and migrate every call site (plan § Test support)
- [x] 10. Delete `the_column_type_map_takes_the_first_declared_field_of_a_case_folded_name` (plan § Dead Code Removal)
- [x] 11. Verification: unit tests, golden SQL unchanged, lint and format, build, E2E (local, Lakekeeper, Unity), manual checks
