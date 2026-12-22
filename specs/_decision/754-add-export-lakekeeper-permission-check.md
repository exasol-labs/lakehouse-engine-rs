# Decisions: add-export-lakekeeper-permission-check

## ADR: Export writer spec signed under the CONNECTION password

**ID:** export-writer-spec-signed-under-connection-password
**Plan:** add-export-lakekeeper-permission-check
**Status:** Accepted

### Context

A holder of the export role can call the export script directly in a `SELECT` with a writer spec of their own, and a writer that creates a table appends to any table that carries the spec's export ID. Only the engine's scripts can read the CONNECTION password, and the export keeps no secret of its own.

### Decision

While the Lakekeeper permission check is on, the export signs the exporting user and the whole writer spec with a keyed hash under a key derived from the CONNECTION password. Each writer refuses a spec whose signature does not match, and asks Lakekeeper again.

### Options Considered

| Option | Verdict |
|--------|---------|
| Sign the writer spec, and ask Lakekeeper again in each writer | ✓ Chosen: refuses a forged or edited spec and a right revoked after the statement started |
| Only ask Lakekeeper again | ✗ Rejected: a forged spec that carries a table's export ID still appends to that table |
| Only sign the writer spec | ✗ Rejected: a right revoked after the statement started still lets the writers write |

### Consequences

- The signature assumes that exporting users hold only the script-scoped `ACCESS` grant. A wider grant lets their own scripts read the CONNECTION password and sign any spec.
- An `ALTER CONNECTION` that changes the password during an export fails the writers that have not opened the table.
