# Intent: refactor-pushdown-virtual-tables

## Interview

- Q: Where is each involved table (identifier and typed columns) built, given that many unit-test fixtures build requests without identifier or column notes?
  A: In `AdapterRequest::parse`. The checked request model holds the tables, and the test request builder writes default notes, so fixtures keep working and golden SQL outputs stay identical.
  Rejected: a separate step after parse, so the request and its tables travel as two values.
- Q: An unreadable column note, an all-refused table, or a refused partition column now fails before the permission check and before the undeclared-column check. How does the plan record the new order, given the ADR `permission-check-runs-on-the-parsed-request-before-planning`?
  A: Direction only. Note errors belong to reading the request, not to planning, so the ADR stays true, and no spec or ADR changes.
  Rejected: a new ADR superseding it; a THEN step in `vs-adapter/column-source-notes` with a test of the order.
- Q: Include the name lookups outside the issue's list: `TableScanResolver::distinct_counts` matching statistics columns by upper-cased source name, and `ResolvedJoinSide` carrying the table name and identifier as strings?
  A: Also those two. `ResolvedJoinSide` holds a `&VirtualTable`, and `distinct_counts` reads the columns' declarations.
  Rejected: issue scope only.
- Q: Where do `VirtualTable` and `VirtualColumn` live, given that the permission check, the statement state, and the pushdown planner all use them, and `pushdown/scan_catalog.rs` already imports `permission.rs`?
  A: A new adapter-level module `adapter/virtual_table.rs`, built on `table_identity` and `column_notes`, so no import cycle between `pushdown` and `permission`.
  Rejected: `pushdown/request.rs`.
- Q: The review found that test helpers returning a `JoinLeaf` or `ResolvedJoinSide` from request JSON own no request to borrow from, and that the type-map helpers build maps from parallel lists of names, types, and fields. How should the test side change?
  A: "We should give the test code the same love as production code, with the needed helpers to be able to build clean tests, even if this means a big refactor on the test side also."

## Directions

- [D1] No spec delta; every scenario stays true and only the order of errors changes, which no scenario states.
- [D2] `VirtualTable::read` runs the declared-schema check (every column refused, a refused partition column) once per table, so those errors also precede the permission check and the undeclared-column check; the issue's order-of-errors paragraph accepts it.
- [D3] The OPA input lists a table's readable columns, then its refused ones, as today; the source-name order is derived from the declared schema, so the OPA request body and its unit test stay unchanged.
- [D4] The note errors move outside the adapter's error redaction, as the identifier-note error already is; their text holds table and column names, refusal reasons, and the JSON parser's message, all read from the notes, never from the CONNECTION.
- [D7] `VirtualTable::read` reads every table in `involvedTables`, so an involved table that no plan resolves also fails the request on an unreadable note; the plan assumes every involved table is one the plan resolves.
- [D5] A join leaf or a single-table request whose name matches no involved table fails with today's "no readable identifier note" text, so the error texts the issue pins stay byte-identical.
- [D6] `ColumnTypes::of` keys each entry by the column's upper-cased Exasol name, as today, so the type map and every golden SQL fixture stay byte-identical.
- [D8] Each column's own declaration replaces the match by name, which keeps every type map identical because each Exasol column name is the uppercase fold of its source name (`vs-adapter/column-source-notes` Background).
- [D9] Tests own their parsed request through `ParsedFixture` and borrow joins and sides from it; `Arc<VirtualTable>` in production is rejected because it would change production ownership only for tests.
