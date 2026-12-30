# Decisions: fix-scan-sql-nesting-depth

## ADR: Empty Strings Read as NULL at Their Two Producers, Except Over Non-Empty Text

**ID:** empty-strings-read-as-null-except-over-non-empty-text
**Plan:** fix-scan-sql-nesting-depth
**Status:** Accepted
**Supersedes:** empty-strings-read-as-null-at-their-two-producers

### Context

Exasol has no empty string, and DataFusion keeps `''` as a value, so the scan reads an empty string as NULL where one enters: a string column inside an expression and a text function result. Wrapping every text function result in `nullif(..., '')` doubles the nesting of nested text functions, and UPPER, LOWER, INITCAP, and REVERSE map every character to at least one character, so they return a non-empty string for every non-empty argument.

### Decision

The scan translator renders a string column inside an expression and a text function result as `nullif(x, '')`. A function that the function table declares as keeping a non-empty argument non-empty gets no wrapper when its argument is already free of empty strings. UPPER, LOWER, INITCAP, and REVERSE declare it.

### Consequences

- A new function declares that it keeps a non-empty argument non-empty only when every non-empty argument yields a non-empty result. A wrong declaration returns `''` where Exasol returns NULL.
