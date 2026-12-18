# Feature: OPA Permission Decisions

With the OPA permission check on, each pushdown asks OPA whether the querying user's Trino user may read the columns it reads from each table, together with the columns of the table's row filters, unless an earlier pushdown of the statement was allowed that exact column set for that table. A denied table, or a request without a boolean decision, refuses the whole query.

## Background

* `access-control/opa-permission-check` turns the check on, maps the querying user to a Trino user, and fixes the authorization input that the adapter sends to OPA.
* OPA answers HTTP 200 with `{"result": true}` or `{"result": false}`, and HTTP 200 with `{}` when the address names no decision.
* Creating, refreshing, and altering a virtual schema ask OPA nothing, so the table listing shows tables that a querying user may not read.

## Scenarios

### Scenario: OPA decides every table before the statement first reads it

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a statement whose pushdown requests have any shape: row scan, single-group aggregate, grouped aggregate, COUNT(DISTINCT), top-N, a qualified fallback wrapper, or a join, a self-join included
* *WHEN* OPA allows the catalog and every table that the statement reads
* *THEN* each pushdown request that reads a table with a column set that no earlier pushdown of the statement on the virtual schema was allowed for that table SHALL send one `AccessCatalog` request and one `SelectFromColumns` request per distinct such table, before it reads the metadata of any of those tables
* *AND* a pushdown request that reads each of its tables with a column set that an earlier pushdown of the statement was allowed for that table SHALL send no request to OPA, and no decision SHALL outlive the statement
* *AND* each request SHALL carry the bearer token of the statement's one catalog session, so the check adds no OAuth2 grant
* *AND* when no row filter applies to any of its tables (`access-control/opa-row-filters`), the pushdown SQL SHALL be byte-identical to the SQL that the same request yields with the check off

### Scenario: OPA decides the columns that a query reads

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and an OPA policy that allows a user a table except for its column `secret`
* *WHEN* the user queries the table
* *THEN* a query that does not read `secret` SHALL return the table's rows, also `SELECT COUNT(*)`, which SHALL return the table's row count
* *AND* a query that reads `secret` in its select list, a filter, a `GROUP BY` key, an `ORDER BY` key, an aggregate argument, or a join condition, or through `SELECT *`, SHALL receive the denial of "A denial by OPA refuses the whole query"
* *AND* a user whom the policy denies the whole table SHALL receive that denial also for `SELECT COUNT(*)`

### Scenario: A later pushdown reuses a decision only for the same column set

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a statement with several pushdown requests over one table, such as the branches of a `UNION ALL`
* *WHEN* OPA has allowed an earlier pushdown of the statement to read a column set of the table, and a later pushdown reads the table
* *THEN* a later pushdown that reads exactly that column set SHALL send no request about the table
* *AND* a later pushdown that reads any other column set, a subset or `[]` included, SHALL send a `SelectFromColumns` request with every column it reads from the table, so OPA judges each column set whole

### Scenario: A denial by OPA refuses the whole query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and a pushdown request over one or more tables
* *WHEN* OPA answers `{"result": false}` for the catalog or for a table
* *THEN* the adapter SHALL refuse the whole query, and MUST NOT read any table's metadata or return any SQL
* *AND* the error SHALL name the Exasol user, the Trino user, and every denied table, and MUST NOT name a table that OPA allows
* *AND* for each denied table, the error SHALL name the columns that its `SelectFromColumns` request asked about, lower-cased as OPA received them, as Trino's denial names the requested columns, or state that the request asked about no column
* *AND* when OPA denies the catalog, the error SHALL name the Trino catalog and count every table that the request checks as denied

### Scenario: An OPA request without a boolean decision refuses the query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and a pushdown request
* *WHEN* OPA cannot be reached, stays silent, rejects the token, answers a non-2xx status, or answers a 2xx body whose `result` is absent or not a JSON boolean, such as `{}` or `{"result": {"allow": true}}`
* *THEN* the adapter SHALL refuse the query and MUST NOT read any table's metadata, so an answer that it cannot read never counts as allowed
* *AND* the error SHALL name `opa_policy_uri`, the HTTP status, if any, and the redacted answer body, if any
* *AND* for a 2xx body without `result`, the error SHALL state that `opa_policy_uri` names no decision
* *AND* no error or log line SHALL contain the CONNECTION's `token`, `client_id`, `client_secret`, `oauth2_server_uri`, or `scope`, or the session's bearer token, even when the answer body echoes them

### Scenario: The OPA policy decides a live Exasol user's query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` over a Lakekeeper warehouse, an OPA policy that allows what the Lakekeeper OPA bridge allows except reading one column of one table, and an Exasol user whose Lakekeeper principal holds a grant on that table and on a second table, and none on a third
* *AND* a CONNECTION identity without a Lakekeeper grant that includes `can_read_assignments`, because the bridge asks Lakekeeper with its own client
* *WHEN* the user queries each table
* *THEN* the query over the second table SHALL return the table's rows, and the query over the third table SHALL receive the denial of "A denial by OPA refuses the whole query"
* *AND* a query over the table with the denied column SHALL receive that denial when it reads that column, and SHALL return the table's rows when it reads only other columns
* *AND* once the grant on the second table is revoked, the same query over it SHALL receive that denial
* *AND* a second Exasol user without a grant who queries the first user's view over the second table SHALL receive that denial under the second user's own Trino user name, because the check maps the user who runs the query and not the owner of the view
