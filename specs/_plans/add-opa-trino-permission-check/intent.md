# Intent: add-opa-trino-permission-check

## Interview

- Q: Which Trino operations should the engine ask OPA about for a table read? The issue names only the table read (`SelectFromColumns`). Trino always asks `AccessCatalog` first, so a policy that blocks a user only at catalog level would be missed.
  A: AccessCatalog + table. One extra small request per check, sent alongside the table requests.
  Rejected: table read only; ExecuteQuery + catalog + table.
- Q: Which CONNECTIONs may set `permission_check = 'OPA_TRINO'`? The issue authenticates to OPA with the CONNECTION's catalog bearer token, which does not exist under SigV4 or without catalog auth.
  A: Iceberg REST with bearer. Requires the Iceberg REST kind plus `token` or `client_id`/`client_secret`. Anything else is refused at create, refresh, set, and query. The URI does not need to end in `/catalog`.
  Rejected: Iceberg REST with an optional bearer; every catalog kind.
- Q: What should happen when `opa_policy_uri` or `opa_trino_catalog` is set but `permission_check` is not `OPA_TRINO` (absent, empty, or `LAKEKEEPER`)?
  A: Ignore them, consistent with `user_mapping` while the check is off.
  Rejected: refuse the CONNECTION.
- Q: May `opa_policy_uri` use plain `http://`? The request carries the catalog bearer token, and a forged answer could allow a read.
  A: Always accept, same as the catalog address today.
  Rejected: only with `ALLOW_HTTP`; HTTPS only.

## Directions

- [D1] The adapter lower-cases schema, table, and column names as Trino does; sent as stored, `SECRET` and `DENIED_COLUMN` passed the deny rule that refuses `secret`.
- [D2] The columns come from the virtual table's column notes, because the check runs before the metadata is read. After a source column is renamed, OPA sees the old name until `REFRESH`.
- [D3] `AccessCatalog` is asked once per pushdown that checks a new table, not once per statement, so the statement keeps no new state.
- [D4] The input carries an empty `groups` list and no `softwareStack` or `queryId`, because the engine is not Trino and groups are out of scope. A rule that allows by group therefore refuses, and a rule that denies by group is skipped.
- [D5] The Trino catalog name is sent exactly as configured, because the operator can state it in `opa_trino_catalog`.
- [D6] `opa_policy_uri` must be an absolute `http` or `https` URL without user information, because errors show it.
- [D7] A mapped Trino user name with a whitespace or control character is refused, because both modes share one `user_mapping` rule.
- [D8] `docs/security.md` states that Trino row filters and column masks are not applied, so an allowed table returns every row and value.
- [D9] The test policy gains a rule that denies one user the catalog and a mixed-case table, because no existing fixture separates those refusals from a missing grant.
- [D10] The input shape is taken from Trino 476's source, not from a captured request, because the stack runs no Trino.
- [D11] A table named like a Trino metadata table, such as `t$history`, gets no special handling. Lakekeeper accepts the name, and OPA decides it on the table `t`.
