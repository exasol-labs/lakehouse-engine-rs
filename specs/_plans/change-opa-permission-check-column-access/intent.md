# Intent: change-opa-permission-check-column-access

## Interview

- Q: OPA answers one boolean for a table's whole column set, so the adapter does not know which column caused a denial. How should the error name columns, given that #751 asks for "every denied column"?
  A: Name read columns, as Trino: no extra requests, the error lists the columns the denied request asked about, the way Trino's `Cannot select from columns [..]` does, which may include allowed columns.
  Rejected: probe OPA once per read column after a denial and name only the denied ones.
- Q: For a query that reads no column of a table (`COUNT(*)`, `SELECT 1 FROM t`), Trino's source sends `SelectFromColumns` with `"columns": []`. Should the adapter send the same?
  A: Send `[]` like Trino.
  Rejected: send every column, which refuses `COUNT(*)` on a table with any denied column.
- Q: The adapter caches each statement's admitted tables by name. With column-level checks a later pushdown of the same statement can read other columns of an admitted table. When should it ask OPA again? (The user asked whether the adapter caches permission checks at all; it does, per statement only, in `StatementCatalog`.)
  A: "the cache has to include the list of authorized columns so far, we can reuse if it's a subset, if it's another set with columns in common, we only have to ask for the new columns, and then store in the cache the union of the previous set and the new set"
  Rejected: reuse only for the exact same column set; drop the cache for OPA.
- Q: With the union rule, a rule over a combination of columns can be bypassed within one statement, though no known policy has one. Keep it?
  A: "we should be in the safe side, so maybe we should change the direction here, and only hit the cache on exact column match". This replaces the union rule above: a later pushdown reuses a decision only for the identical column set, and otherwise asks about every column it reads.
- Q: #771 (the one-time `VirtualTable` model of each involved table) touches the same code. Should it ship before this plan?
  A: Yes. #771 shipped first, and this plan is adapted to its model.
- Q: Which of the first review's non-blocking findings should the adapted plan fold in: `columns` in the table's declared order; the permission gate returning each table's admission; a denied user's `COUNT(*)` in the E2E shapes; proving each clause through `EXPLAIN VIRTUAL` and trimming unit cases that E2E covers?
  A: All four.

## Directions

- [D1] In a single-table request every column belongs to that table; in a join a column belongs to the table its `tableName` names, compared as join planning compares it.
- [D2] `HAVING` columns count as read, though #751 does not list the clause; Trino checks every column a query references.
- [D3] An absent select list (`SELECT *`) asks about every declared column, refused ones included, as the check does today for every request.
- [D4] The error names every column of the denied request, which is every column the pushdown reads from that table, as Trino's denial names its requested columns.
- [D5] Every pushdown request that sends a `SelectFromColumns` request also sends one `AccessCatalog` request, as today; the catalog decision stays per request.
- [D6] The Lakekeeper check keeps table-level admission: a table Lakekeeper admits counts as admitted for all its columns, so a new column set never re-asks Lakekeeper.
- [D7] The permission check runs right after a pushdown request is parsed and before it is planned. For each involved table it asks about the read columns unless a check of the statement admitted the table whole or allowed that exact column set, and sends nothing when no table needs a check. The one function that loads a table refuses a table that no check of the statement admitted. ADR: yes, criterion 2 (long-lived constraint), ADR search: `permission-check-runs-on-the-parsed-request-before-planning` decides per-table admission, supersedes permission-check-runs-on-the-parsed-request-before-planning, § Constraints
- [D8] The E2E tests assert only results that hold in any order of a statement's `UNION ALL` branch pushdowns, because that order is not established.
- [D10] Which select list Exasol pushes for `SELECT id FROM t` on a virtual schema whose `EXCLUDED_CAPABILITIES` withdraws `SELECTLIST_PROJECTION` is not established; if it sends none, that schema asks about every column. Verify live during implementation and document the observed result in `docs/security.md` § Limits.
- [D11] A `UNION ALL` statement mixing numeric and string branches may fail on types, not the check; the E2E statements read string columns in both branches (`name` and `secret`), and the proxy-count branches read `[id]` and `[id, name]`, which tells exact-match reuse from subset reuse.
- [D12] `assert_refused` takes an expected column list per denied table.
- [D13] The check decides on the columns Exasol pushes, which can be fewer than the SQL text names, such as a subquery column the outer query never uses. Verify live during implementation and document the result in `docs/security.md` § Limits.
- [D14] The Lakekeeper denial text is unchanged: only the OPA denial names columns.
