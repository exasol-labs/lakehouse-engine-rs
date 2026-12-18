# Decisions: add-opa-row-filters

## ADR: OPA row filters run in each table's scan

**ID:** opa-row-filters-run-in-each-tables-scan
**Plan:** add-opa-row-filters
**Status:** Accepted

### Context

An OPA row filter restricts which rows of a table a user may read. A filter applied after an aggregate, DISTINCT, ORDER BY, LIMIT, or the NULL-padding of an outer join changes the result in a way the policy does not intend.

### Decision

The row filter runs in the scan of each table reference and never in the Exasol wrapper. It joins the scan filter, or, for the NULL-padded leg of a left outer broadcast pair, the pair's join condition, so it applies before any aggregate, DISTINCT, ORDER BY, LIMIT, or NULL-padding.
