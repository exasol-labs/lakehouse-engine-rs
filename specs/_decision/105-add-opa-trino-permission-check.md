# Decisions: add-opa-trino-permission-check

## ADR: The permission check runs on the parsed request, before planning

**ID:** permission-check-runs-on-the-parsed-request-before-planning
**Plan:** add-opa-trino-permission-check
**Status:** Accepted
**Supersedes:** permission-check-runs-where-a-pushdown-first-reads-table-metadata

### Context

The OPA check asks about every column of a table, and the parsed pushdown request holds each involved table's identifier and columns in one place. The planner takes its table identifiers from the same `involvedTables`.

### Decision

The permission check runs once per pushdown request, right after the request is parsed and before it is planned, over every table in `involvedTables`. The one point that loads a table still refuses a table that the check did not admit.

### Options Considered

| Option | Verdict |
|--------|---------|
| Check the parsed request, and refuse an unadmitted table where it is loaded | ✓ Chosen: one step sees every table with its columns, and no planning path passes them on |
| Check where a pushdown first reads table metadata | ✗ Rejected: each planner passes every table's columns down to the check, although the parsed request already holds them |

### Consequences

- A user who may not read a table gets the refusal before an error of planning, such as an undeclared column.
- A table that the request involves is checked even if no plan reads it. A table that a plan reads and the request does not involve is refused.
