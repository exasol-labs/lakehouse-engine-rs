# Decisions: refactor-lakekeeper-permission-check-placement

## ADR: The permission check runs on the parsed request, before planning

**ID:** permission-check-runs-on-the-parsed-request-before-planning
**Plan:** refactor-lakekeeper-permission-check-placement
**Status:** Accepted
**Supersedes:** permission-check-runs-where-a-pushdown-first-reads-table-metadata

### Context

The parsed pushdown request lists every table it involves, and the planner takes its table identifiers from that same list. The statement's catalog holds the CONNECTION's permission settings, the admitted tables, and the one function that loads a table.

### Decision

The permission check runs right after a pushdown request is parsed and before it is planned. It covers every table in `involvedTables` that the statement has not admitted yet, and sends nothing when there is none. The one function that loads a table refuses a table that no check of the statement admitted. Planning takes no permission argument.

### Options Considered

| Option | Verdict |
|--------|---------|
| Check the parsed request, and refuse an unadmitted table where it is loaded | ✓ Chosen: one step sees every table, and no planner knows about permissions |
| Check where a pushdown first reads table metadata | ✗ Rejected: every planner passes the permission check down to that point |

### Consequences

- A user who may not read a table gets the refusal before an error of planning, such as an undeclared column.
- A table that the request involves is checked even if no plan reads it. A table that a plan reads and the request does not involve is refused.
- A catalog kind that runs no check gets every table refused while the check is on.
