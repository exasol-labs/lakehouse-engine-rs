# Decisions: add-export-lakekeeper-permission-check

## ADR: Export writers bound to the running statement

**ID:** export-writers-bound-to-the-running-statement
**Plan:** add-export-lakekeeper-permission-check
**Status:** Accepted

### Context

A holder of the export role can call the export script directly in a `SELECT` with a writer spec of their own. The parallel writers of one export share the table that the first of them creates, so a creating writer adds its rows to any table that carries its export ID, and it cannot ask Lakekeeper for `commit`, which the exporting user does not hold on a new table.

### Decision

The export ID starts with the IDs of the Exasol session and statement. While the Lakekeeper permission check is on, a creating writer refuses an export ID of any other statement, and every writer asks Lakekeeper again before it opens the table.

### Options Considered

| Option | Verdict |
|--------|---------|
| Bind the export ID to the statement, and ask Lakekeeper again in each writer | ✓ Chosen: a copied or repeated writer spec reaches no table of an earlier statement, and no secret is involved |
| Sign the writer spec under a key derived from the CONNECTION password | ✗ Rejected: a user can repeat their own signed writer spec into the table it created, a password change breaks a running export, and a user whose own scripts can read the CONNECTION can sign any spec |
| Only ask Lakekeeper again | ✗ Rejected: a writer spec that carries a table's export ID still adds rows to that table |

### Consequences

- The binding needs Exasol to report the same session and statement ID to the export call and to every writer, and a new statement ID to every later statement.
- A direct call can still choose its own options, such as `allow_http`, for a target that the user holds the right on.
