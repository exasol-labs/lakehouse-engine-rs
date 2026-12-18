# Decisions: add-opa-row-filters

## ADR: OPA row filters as a rewrite of the request

**ID:** opa-row-filters-rewrite-the-request
**Plan:** add-opa-row-filters
**Status:** Accepted

### Context

An OPA row filter restricts which rows of a table a user may read. Trino applies it to the table before any join, so it applies before any aggregate, DISTINCT, ORDER BY, or LIMIT, and before an outer join NULL-pads the table. Join planning already places a WHERE conjunct and a join condition with the right semantics in every plan shape.

### Decision

Before the permission check and planning, the adapter rewrites each table reference's row filter into the pushdown request: into the WHERE, or into the condition of the innermost left outer join that NULL-pads the reference, because a WHERE runs after the padding. Planning then places the filter as it places a user's filter, and a part the scan does not run goes to the Exasol wrapper with WHERE semantics.

### Options Considered

| Option | Verdict |
|--------|---------|
| Rewrite the request, and let planning place the filter | ✓ Chosen: one rewrite, and every plan shape keeps its existing placement |
| Thread the filter through scan-filter and join-condition placement, and refuse a part the scan does not run | ✗ Rejected: adds a placement rule to each plan shape for the same rows |
