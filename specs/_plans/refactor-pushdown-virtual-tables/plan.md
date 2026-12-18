# Plan: refactor-pushdown-virtual-tables

## Summary

Each pushdown request reads every involved table once, when the request model is built, into one `VirtualTable` that holds its Exasol name, its catalog identifier, and its typed, declared columns (#771). The permission check, the single-table plan, each join leg, the type map, and the statistics lookup take that value, so no consumer parses a note or matches columns by name again.

## Context

- The parsed request keeps the adapter's own notes as text: an involved table's identifier note and each column's declaration note are strings, and each consumer parses them itself.
- The identifier note is parsed in three places: `resolve_pushdown_identifier` (`adapter/mod.rs`), `StatementCatalog::admit` (`adapter/statement_state.rs`), and `detect_join` (`adapter/pushdown/joins/planning.rs`). A single-table request goes through the first two, a join through all three.
- Under `permission_check = 'OPA_TRINO'` the column notes are parsed twice: by `source_columns` (`adapter/permission.rs`) for the check, then by `TableScanResolver::resolve` (`adapter/pushdown/scan_resolution.rs`) for the plan, once per table reference.
- Exasol sends one entry per column with its name, type, and note together. `involved_columns` splits them into a type list and a note list, `TableNotes::declared_schema` splits the notes into readable fields, partition names, and refused columns, and `ColumnTypes::of` joins them back by upper-cased name.
- A table has no type of its own: its identifier and columns travel as separate arguments, or as the tuple `(TableIdentifier, TableNotes)` in `ScanCatalog::authorize`. A join leaf carries the table's name and identifier and looks its columns up by name, `ResolvedJoinSide` carries the name and identifier again as strings, and `TableScanResolver::distinct_counts` matches statistics columns against the pruned schema by upper-cased source name.
- The architecture delta (`architecture.md` in this plan) adds the `virtual-table` component and updates the pushdown-planner and vs-adapter entries.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| none | none | No spec delta: every scenario stays true (intent.md D1) |

## Impact

None for query results whose involved tables all carry readable notes, pushdown SQL, the OPA and Lakekeeper requests, the persisted notes, and the `ScanSpec` wire format. No virtual schema needs a `REFRESH`.

One observable change: an unreadable column note, a table whose every column is refused, and a refused partition column now fail the request before the permission check and before the undeclared-column check (intent.md D2). Each error names the virtual table and its columns. The all-refused and refused-partition errors also carry each recorded refusal reason, and the unreadable-note error carries the JSON parser's message. `docs/security.md` ("What the check does not enforce") states that every user who may query the virtual schema sees table names, column names, and column types. The error texts do not change.

## Design

### The model

A new module `crates/lakehouse-engine/src/adapter/virtual_table.rs` holds:

```rust
/// A virtual table that the pushed query reads.
pub(crate) struct VirtualTable {
    pub name: String,               // in Exasol, as involvedTables sends it
    pub source: TableIdentifier,    // in the catalog, from the identifier note
    pub columns: Vec<VirtualColumn>,
}

pub(crate) struct VirtualColumn {
    pub name: String,               // in Exasol, as involvedTables sends it
    pub exa_type: ExasolType,
    pub source: ColumnDeclaration,  // the column note
}
```

- `VirtualTable::read(InvolvedTable) -> Result<VirtualTable, UdfError>` reads the identifier note through `table_identity`, then each column note through `column_notes`, in column order, then checks the declared schema once (every column refused, a refused partition column). The first unreadable note fails the call.
- `VirtualTable::declared_schema(&self) -> DeclaredSchema` derives the `LoadedTable::prune` input: readable fields, partition names ordered by position, refused columns. It is the one derivation, so `ensure_scannable` and the prune input cannot disagree.
- `VirtualTable::source_column_names(&self) -> Vec<String>`: the readable source names, then the refused ones, as `source_columns` returns them now (intent.md D3).
- `VirtualTable::column(&self, upper_name) -> Option<&VirtualColumn>`: the one lookup of a request column by its upper-cased Exasol name, used by attribution's declared-column check and by `distinct_counts`.

### Module ownership

- `table_identity` keeps the identifier note format and its error text. `read_identifier` takes the involved table's name and note (`&InvolvedTable`), with no request lookup. A helper there returns the same "no readable identifier note" error for a name that matches no involved table (intent.md D5).
- `column_notes` keeps the column note format and its error text. `ColumnDeclaration::read(table, column, note: Option<&str>)` replaces the parse loop of `TableNotes::declared_schema`. `DeclaredSchema` and `ensure_scannable` stay. `TableNotes` goes.
- `virtual_table` composes the two and owns no format.

### Call sites

| Site | Today | After |
|------|-------|-------|
| `AdapterRequest::parse` (`pushdown/request.rs`) | keeps `Vec<InvolvedTable>` | reads each into a `VirtualTable`; `involved_tables()` returns `&[VirtualTable]`, and `involved_table(name)` returns `Option<&VirtualTable>` |
| `handle_pushdown_request` (`adapter/mod.rs`) | `resolve_pushdown_identifier` | removed; the single-table path takes `request.involved_tables().first()` and fails with today's `pushdown request missing involvedTables[0].name` |
| `StatementCatalog::admit` | `read_identifier` + `involved_columns(..).notes` per table | iterates `&VirtualTable`, calls `check_identifier(&table.source.name)`, collects unadmitted `&VirtualTable`s |
| `ScanCatalog::authorize`, `PermissionGate::authorize` | `&[(TableIdentifier, TableNotes)]` | `&[&VirtualTable]`; Lakekeeper reads `table.source`, OPA reads `table.source.name` and `table.source_column_names()` |
| `handle_pushdown` (`pushdown/mod.rs`) | `table: &TableIdentifier` + `involved_columns(first)` | `table: &VirtualTable` |
| `TableScanResolver::resolve` | `(&TableIdentifier, filter, &InvolvedColumns)`, parses the notes | `(&VirtualTable, filter)`; `ColumnTypes::of(table, binary_as_string)` and `loaded_table(&table.source)`, and the prune gets `table.declared_schema()` |
| `ColumnTypes::of` | matches types to declared fields and refusals by upper-cased name | loops over `table.columns`: key is the upper-cased Exasol name (intent.md D6), `binary` from the column's own `source_type` unless refused, `refused` from its own declaration |
| `TableScanResolver::distinct_counts` | matches each asked name against the pruned `scan.logical_schema` | takes the `&VirtualTable` and asks the `source_type` of each named column that is not refused |
| `JoinLeaf` (`joins/planning.rs`) | `table_name`, `table_alias`, `table_identifier` | `table_alias` and `table: &'r VirtualTable`; `DetectedJoin` and `JoinShape` take the lifetime |
| `detect_join` | `read_identifier(request, leaf)` per leaf | binds each leaf to `request.involved_table(name)`, with the D5 error on a miss |
| `ResolvedJoinSide` | `table_name: String`, `table_identifier: String` | `table: &'r VirtualTable`; its readers use `table.name` |
| `ensure_columns_declared`, `JoinLegs::ensure_columns_declared` | `&[&InvolvedColumns]` | `&[&VirtualTable]`, asking `column(upper_name)` |
| `JoinLegs::for_single_scan` | reads `involved_tables().first()` name | unchanged in behavior, reads the `VirtualTable` name |

`vs-expression` keeps both notes as text: its `InvolvedTable` and `InvolvedColumn` do not change.

### Test support

The test side is redesigned with the same care as the production side (`specs/testing.md` § Test code). Every test builds a `VirtualTable`, a request, a join, and a join side through support builders. No test spells a `VirtualTable`, `VirtualColumn`, `JoinLeaf`, or `ResolvedJoinSide` as a struct literal, and no test builds a type map from parallel lists of names, types, and fields.

**One builder for a virtual table.** A new support module `crates/lakehouse-engine/src/adapter/virtual_table_test_support_tests.rs` opens with a doc line saying it builds virtual tables and their notes. It holds `VirtualTableBuilder`:

```rust
virtual_table("ORDERS")                    // identifier defaults to `ns.orders`
    .identifier("sales.eu.Orders")         // optional
    .column("ID", ExasolType::decimal(20, 0))   // default declaration
    .binary("PAYLOAD", field)              // the column's own LogicalField
    .refused("SHAPE", "not read")
    .partition("YEAR", 0)
    .build()                               // -> VirtualTable
```

- `.column` gives the default declaration: a nullable, non-binary field under the column's lower-cased name, with no partition and no refusal. Most tests set only names and types.
- `.declared(name, field)`, `.binary(name, field)`, `.refused(name, reason)`, and `.partition(name, position)` set one column's own declaration. Each argument belongs to one column, so no builder matches fields to columns by name.
- `.build()` goes through `VirtualTable::read`, so a fixture passes the production checks.
- `.involved_json()` renders the `involvedTables` entry with the identifier note and every column note. The request builder writes its tables through it, so a request fixture and a directly built `VirtualTable` carry the same notes.
- `.column_types()` and `.column_types_under(binary_as_string)` return `ColumnTypes::of(&self.build(), ..)`.

**The request builder writes notes.** `pushdown_request(table, columns)` and `PushdownRequestBuilder::table` take their columns through `VirtualTableBuilder`, so every request fixture carries an identifier note and a column note per column, and `adapter_request` parses every existing fixture. A new `PushdownRequestBuilder::virtual_table(VirtualTableBuilder)` adds a table with binary, refused, or partition columns. `with_identifier_notes`, `with_iceberg_notes`, `with_notes`, and `with_delta_notes` stay for the fixtures that need a format's exact notes, and override the defaults. A test that proves a missing or unreadable note removes the note from its request through one helper, `without_note(request, table, column)` or `without_identifier_note(request, table)`.

**Requests own the tables that joins borrow.** `JoinLeaf` and `ResolvedJoinSide` borrow a `VirtualTable` from the parsed request, so a helper cannot return them from a `&Json` alone. `pushdown/test_support_tests.rs` gets `ParsedFixture`, which owns the request JSON and its `AdapterRequest`, and hands out borrowed views:

```rust
let fixture = parsed(&join_request(...));
let join = fixture.join();                       // DetectedJoin<'_>
let sides = fixture.sides(&[files_of_orders, files_of_customer]);   // Vec<ResolvedJoinSide<'_>>
let types = fixture.first_table().column_types(false);
```

- `parsed(&Json) -> ParsedFixture` replaces `adapter_request` where a test needs a borrowed view. `adapter_request` stays for the tests that need only the request.
- `ParsedFixture::join()` and `join_shape()` replace `detected_join(&Json)` and `join_shape(&Json)` (49 and its sibling call sites).
- `ParsedFixture::sides(..)` and `side(leg, files)` replace `request_sides`, `request_typed`, `resolved_side`, `customer_orders_sides`, `resolved_customer_side`, and `resolved_orders_side`. Each side takes its type map from its leg's `VirtualTable`, as `TableScanResolver::resolve` does.
- `ParsedFixture::leaf(name, alias)` replaces the three private `leaf()` helpers in `joins/statistics_tests.rs`, `joins/condition_filters_tests.rs`, and `joins/attribution_tests.rs`.
- `ParsedFixture::first_table()` replaces `first_table_column_types`.

`Arc<VirtualTable>` in production is rejected: it would change production ownership only so a test helper can return an owned value (`specs/testing.md` § Test code, "No production function exists only so a test can inject a value").

**Type-map helpers.** `column_types(columns)` stays as the one shared short form, `virtual_table("T").columns(columns).column_types()`, because most of its 139 call sites need only names and types. `declared_column_types`, `column_types_under`, `refusing_column_types`, and `involved_of` are removed. Their callers move to builder chains that declare each binary or refused column on the column itself.

**Declarations move from the side to the request.** A test that today declares a binary or refused column only on a resolved side (`side.scan.logical_schema` or `side.scan.refused_columns`), such as `binary_detection_resolves_a_shared_column_name_per_leg`, declares it on the column of the request fixture through `.binary` or `.refused`, which is where production reads it. Its assertion does not change.

**Note-level helpers.** `involved_notes` and `resolve_from_notes` build a `VirtualTable` from `(table, notes)` through `VirtualTable::read`, so the format reader tests keep their exact Iceberg, Delta, and Parquet notes.

**Assertions.** Every assertion stays unchanged, except the deleted test listed under Dead Code Removal. The edits are setup and call sites (`specs/testing.md` § Regression guards).

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Struct + method | `TableNotes`, `TableNotes::declared_schema`, `TableNotes::unreadable` in `crates/lakehouse-engine/src/adapter/column_notes.rs` | Replaced by `ColumnDeclaration::read` and `VirtualTable::read` |
| Struct + fns | `InvolvedColumns`, `InvolvedColumns::declares`, `involved_columns` in `crates/lakehouse-engine/src/adapter/pushdown/support.rs` | Replaced by `VirtualTable` and `VirtualTable::column` |
| Fn | `involved_table` in `crates/lakehouse-engine/src/adapter/pushdown/joins/planning.rs` and its re-export in `joins/mod.rs` | A join leaf holds its `VirtualTable` |
| Fn | `resolve_pushdown_identifier` in `crates/lakehouse-engine/src/adapter/mod.rs` | The request model holds the identifier |
| Fn | `source_columns` in `crates/lakehouse-engine/src/adapter/permission.rs` | Replaced by `VirtualTable::source_column_names` |
| Re-export | `pub(crate) use support::involved_columns` in `crates/lakehouse-engine/src/adapter/pushdown/mod.rs` | No caller left |
| Field | `ResolvedJoinSide::table_identifier`, `ResolvedJoinSide::table_name`, `JoinLeaf::table_name`, `JoinLeaf::table_identifier` | Read from the held `VirtualTable` |
| Test | `the_column_type_map_takes_the_first_declared_field_of_a_case_folded_name` in `crates/lakehouse-engine/src/adapter/pushdown/support_tests.rs` | Pins the matching by name that the change removes. Each column holds its own declaration, so the input cannot be built (`specs/testing.md` § Regression guards) |
| Test helpers | `declared_column_types`, `column_types_under`, `refusing_column_types`, `involved_of`, `first_table_column_types`, `request_typed`, `request_sides`, `detected_join(&Json)`, `join_shape(&Json)` in `pushdown/test_support_tests.rs`; `resolved_side`, `customer_orders_sides` in `joins/joins_tests.rs`; `resolved_customer_side`, `resolved_orders_side` in `dispatch_golden_tests.rs`; the private `leaf()` helpers in `joins/statistics_tests.rs`, `joins/condition_filters_tests.rs`, `joins/attribution_tests.rs` | Replaced by `VirtualTableBuilder` and `ParsedFixture` (§ Test support) |
| Tests | The four `declared_schema` tests listed under Scenario Coverage, in `crates/lakehouse-engine/src/adapter/column_notes_tests.rs` | Move to `crates/lakehouse-engine/src/adapter/virtual_table_tests.rs` with their names and expected values, as the parse moves (`specs/testing.md` § Regression guards) |

## Verification

### Scenario Coverage

The plan adds and changes no scenario. These existing tests prove the scenarios the refactor touches stay true. Their assertions do not change, except the call sites the new signatures require (`specs/testing.md` § Regression guards).

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| `vs-adapter/column-source-notes`: Pushdown takes the declared schema from the column notes for every kind | Integration | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `pushdown_plans_from_column_notes_without_reading_a_footer` |
| `vs-adapter/column-source-notes`: A partition column's note carries its position among the partition columns | Integration | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs`, `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `partition_column_notes_carry_their_position`, `unity_parquet_table_is_listed_and_returns_its_rows_and_partition_values` |
| `vs-adapter/column-source-notes`: A refused column's note records its refusal and the column stays declared | Integration | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `direct_storage_refused_column_note_records_the_refusal` |
| `vs-adapter/column-source-notes`: A request that reads no column never emits a refused column | Integration | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `no_route_emits_a_refused_column_the_request_does_not_name`, `every_route_refuses_a_request_that_names_or_emits_a_refused_column` |
| `vs-adapter/column-source-notes`: A column without a readable note fails the pushdown naming the fix | Unit | `crates/lakehouse-engine/src/adapter/virtual_table_tests.rs` (moved from `column_notes_tests.rs`) | `missing_or_unreadable_note_names_table_column_and_refresh`, `a_table_is_refused_as_a_whole_only_when_every_column_is_refused`, `a_refused_partition_column_fails_the_parse_naming_the_column_and_its_reason`, `partition_columns_are_ordered_by_their_recorded_position_not_by_column_order` |
| `vs-adapter/column-source-notes`: A source change after the last REFRESH plans against the declaration | Integration | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` | `source_change_after_refresh_plans_against_the_declaration` |
| `access-control/opa-permission-check`: The adapter sends Trino's authorization input for reading a table | Integration + Unit | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs`, `crates/lakehouse-engine/src/adapter/permission_tests.rs` | `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table`, `opa_check_sends_the_configured_trino_catalog_name`, `opa_is_asked_about_every_column_by_its_source_name` |
| `access-control/opa-permission-check`: OPA decides every table before the statement first reads it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_every_query_shape`, `an_opa_checked_statement_asks_once_per_new_table` |
| `access-control/opa-permission-check`: A denial by OPA refuses the whole query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `the_opa_policy_decides_each_fixture_tables_query`, `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog` |
| `access-control/opa-permission-check`: OPA decides Iceberg and generic tables under the Lakekeeper kind | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind` |
| `access-control/lakekeeper-permission-decisions`: One batch-check per pushdown decides every table that no earlier pushdown of the statement checked | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs`, `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `permission_check_decides_every_single_table_shape`, `permission_check_covers_generic_tables` |
| `access-control/lakekeeper-permission-decisions`: A denied table refuses the whole query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` | `permission_check_refuses_a_join_unless_the_user_may_read_both_tables`, `permission_check_refuses_the_same_query_once_a_grant_is_revoked` |
| `pushdown-joins/*` (broadcast, N-scan, outer joins, statistics) | Integration | `crates/lakehouse-e2e/tests/e2e_local/join.rs`, `left_join.rs`, `join_statistics.rs` | every test in the three modules |
| Generated SQL of every shape | Unit | `crates/lakehouse-engine/src/adapter/pushdown/dispatch_golden_tests.rs` | every golden fixture, byte-identical with no fixture file changed |

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| Pushdown SQL unchanged | On `main` and on the branch, after `make e2e-up` and `make cross-udf-build`, run `exapump sql "EXPLAIN VIRTUAL SELECT o.O_ORDERKEY, c.C_NAME FROM <vs>.ORDERS o JOIN <vs>.CUSTOMER c ON o.O_CUSTKEY = c.C_CUSTKEY WHERE o.O_ORDERKEY < 100"` and the single-table `EXPLAIN VIRTUAL SELECT COUNT(*) FROM <vs>.ORDERS WHERE O_ORDERKEY < 100` against a virtual schema of the local stack | `PUSHDOWN_SQL` is byte-identical between `main` and the branch for both statements |
| Error text unchanged | Under `make lakekeeper-up`, as a user without a grant, run a join of an allowed and a denied table on a virtual schema with `permission_check = 'OPA_TRINO'` | The same denial message as on `main`, naming only the denied table |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Unit tests | `cargo test --workspace --lib` | 0 failures |
| Golden SQL | `git diff --stat main -- crates/lakehouse-engine/src/adapter/pushdown/testdata/` | No changed file |
| E2E (local) | `make e2e-up` then `cargo test --workspace --features lakehouse-e2e/exasol-e2e --test e2e_local -- --test-threads=1 join:: join_statistics:: statement_reuse:: direct_storage::partition_column_notes_carry_their_position direct_storage::direct_storage_refused_column_note_records_the_refusal direct_storage::no_route_emits_a_refused_column_the_request_does_not_name direct_storage::every_route_refuses_a_request_that_names_or_emits_a_refused_column direct_storage::pushdown_plans_from_column_notes_without_reading_a_footer direct_storage::source_change_after_refresh_plans_against_the_declaration` | 0 failures (`join::` also selects `left_join::`) |
| E2E (Lakekeeper) | `make lakekeeper-up` then `cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test -- --test-threads=1 permission_check opa generic_tables::` | 0 failures |
| E2E (Unity) | `make unity-up` then `cargo test --workspace --features lakehouse-e2e/unity-e2e --test e2e_unity_test -- --test-threads=1 unity_parquet_table_is_listed_and_returns_its_rows_and_partition_values` | 0 failures |
| Lint and format | `make fmt-check lint` | 0 errors and warnings, no changes |

The implementing commit references the issue: `Closes #771`.
