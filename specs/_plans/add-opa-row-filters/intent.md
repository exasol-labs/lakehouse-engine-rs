# Intent: add-opa-row-filters

## Interview

- Q: OPA answers `{}` (no `result` key) when the row-filter address names no decision, and Trino's plugin reads that as an empty list, so the table is not filtered. Refuse the query, or follow Trino?
  A: Follow Trino: no filter. Treat `{}` the same as `[]`.
  Rejected: Refuse the query (fail closed, as the permission check does for `{}`).
- Q: Should a CONNECTION that sets `opa_row_filters_uri` be accepted when `permission_check` is not `OPA_TRINO`, given that `opa_policy_uri` and `opa_trino_catalog` are ignored then?
  A: Ignore it, like the other OPA fields: no effect unless `permission_check = 'OPA_TRINO'`.
  Rejected: Reject it.
- Q: The existing filter renderers read a stored empty string or NaN as NULL (Exasol semantics), which differs from Trino, most visibly for `x IS NULL`. Exasol semantics with the null test refused, Exasol semantics with every difference documented, or a separate Trino-semantics renderer?
  A: "in exasol '' is the same as null, this is already documented. Maybe it needs a general note on the security, but don't complicate things."
- Q: Trino may also check the columns a row filter references with `SelectFromColumns`. Should the adapter add the filter's columns to the table's column set?
  A: "verify live what Trino does, and do the same". Verified on Trino 476 with OPA: `GetRowFilters` comes before `AccessCatalog`; `SelectFromColumns` carries the query's columns plus the filter's columns; a user denied a filter column is refused even for `SELECT id`; `COUNT(*)` sends only the filter's columns; with an `identity` override, the filter's columns are checked under that identity instead.
- Q: The plan holds about 14 new or changed scenarios. Ship as one plan, or refuse join pushdown over a filtered table first and add join filtering in a follow-up plan?
  A: One plan.
  Rejected: Split off joins.

## Directions

- [D1] The row filter runs in the scan of each table reference and never in the Exasol wrapper: in the scan filter, which WHERE placement owns, or for a left outer broadcast pair's NULL-padded leg in the pair's join condition, which condition placement owns, so it applies before any aggregate, DISTINCT, ORDER BY, LIMIT, or NULL-padding. ADR: yes, criterion 1, no ADR on row-level filtering; § Data Flow, § Constraints
- [D2] Parse the Trino text with `sqlparser`, made a direct workspace dependency at the version DataFusion already pins, into vs-expression's typed expression, so both existing renderers serve the filter; a second expression model would duplicate them.
- [D3] Comparison, `IN`, and `BETWEEN` operands must all be numeric, all string, or all boolean, and a filter column of any other type refuses the query; Trino refuses `integer = varchar` (verified live), and date and time belong to #753.
- [D4] An identifier matches a declared column without regard to letter case, quoted or not, and a name that matches two columns refuses the query; Trino resolved `SECRET` and `"SECRET"` to `secret` (verified live).
- [D5] A literal `''` reads as NULL, as Exasol reads it, so the whole filter keeps one semantics.
- [D6] An `identity` that is null (Trino 476 applies it as absent, observed live) or equal to the mapped Trino user applies as if absent; any other refuses the query, because only that identity changes which columns are checked.
- [D7] A refusal names the table and the construct or column at fault, never the whole filter text, so a refused user learns no more of the policy than Trino's errors tell.
- [D8] `docs/security.md` gets one general note that filters run with Exasol semantics, where a stored `''` or NaN reads as NULL. `docs/semantic-differences.md` gets no entry, because it lists differences from native Exasol and this is none.
- [D9] The E2E policy decides filters per Exasol user, so one filtered table covers the row-limited user, the user who sees no rows, the unsupported expression, and the unreadable answer.
- [D10] Admission compares and stores each table's read columns united with its row filters' columns, so the row filters are fetched before the admission check and a repeated column set still sends no decision.
