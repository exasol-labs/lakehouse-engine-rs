# Decisions: change-opa-permission-check-column-access

## ADR: Permission check admission per table and column set

**ID:** permission-check-admits-each-table-per-column-set
**Plan:** change-opa-permission-check-column-access
**Status:** Accepted
**Supersedes:** permission-check-runs-on-the-parsed-request-before-planning

### Context

A pushdown request reads a column set of each table it involves. An OPA policy decides on that column set, while Lakekeeper decides on the whole table.

### Decision

The permission check runs right after a pushdown request is parsed and before it is planned. For each involved table it asks about the read columns unless a check of the statement admitted the table whole or allowed that exact column set, and it sends nothing when no table needs a check. The one function that loads a table refuses a table that no check of the statement admitted.

### Options Considered

| Option | Verdict |
|--------|---------|
| Reuse a decision only for the identical column set | ✓ Chosen — OPA judges every column set a pushdown reads whole |
| Reuse a decision for a subset, and ask only about the new columns of another set | ✗ Rejected — a policy rule over a combination of columns could be bypassed within one statement |
