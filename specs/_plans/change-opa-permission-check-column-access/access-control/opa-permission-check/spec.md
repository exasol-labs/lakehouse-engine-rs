<!-- DELTA:CHANGED -->
# Feature: OPA Permission Check

The adapter enforces the access policies that a Trino deployment keeps in Open Policy Agent (OPA), without a change to the policy. When the CONNECTION payload of a virtual schema sets `permission_check` to `OPA_TRINO`, the adapter maps the querying Exasol user to a Trino user and asks OPA, with the authorization input that Trino sends for reading a table, whether that user may read the columns that the query reads from each table before the statement first reads them. The whole query is refused unless OPA allows every table.
<!-- /DELTA:CHANGED -->

## Background

* `permission_check`, `opa_policy_uri`, `opa_trino_catalog`, and `user_mapping` are fields of the CONNECTION payload (`connection/connection-credentials`). `OPA_TRINO` matches in any letter case. An empty field counts as absent.
* `opa_policy_uri` is the address of one OPA decision, such as `https://opa.internal:8181/v1/data/trino/allow`. `opa_trino_catalog` is the Trino catalog name that the policy knows the warehouse by, and defaults to the CONNECTION's `warehouse`.
* `user_mapping` follows the template rules of `access-control/lakekeeper-permission-check`. Its output is the Trino user name, so it carries no `oidc~` prefix: the Lakekeeper OPA bridge adds that prefix itself.
* OPA answers HTTP 200 with `{"result": true}` or `{"result": false}`, and HTTP 200 with `{}` when the address names no decision.
* Lakekeeper decides a generic table (`catalog/lakekeeper-generic-tables`) only under its `generic-table` operation and denies it under `table`. The Lakekeeper OPA bridge, as of v0.15.3, asks only about `table`, so it denies every generic table unless a rule at its `allow_managed` extension point asks about `generic-table`.
* Creating, refreshing, and altering a virtual schema validate the fields and ask OPA nothing, so the table listing shows tables that a querying user may not read.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: The adapter sends Trino's authorization input for reading a table

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a pushdown request of a user that `user_mapping` maps to `alice@corp.net` over the catalog table `Sales.EU.Orders`, whose declared columns are `Id`, `Region`, and `Secret`, and the request reads `Id` and `Region`
* *WHEN* the adapter asks OPA whether the user may read the table
* *THEN* the adapter SHALL POST `{"input": {"context": {"identity": {"user": "alice@corp.net", "groups": []}}, "action": {"operation": "AccessCatalog", "resource": {"catalog": {"name": "<Trino catalog>"}}}}}` to `opa_policy_uri`
* *AND* the adapter SHALL POST the same `context` with the operation `SelectFromColumns` and the resource `{"table": {"catalogName": "<Trino catalog>", "schemaName": "sales.eu", "tableName": "orders", "columns": ["id", "region"]}}`
* *AND* the adapter SHALL lower-case the schema, table, and column names, because Trino does and a policy compares them by letter case, and SHALL send the Trino catalog name exactly as configured
* *AND* `columns` SHALL hold, once each and in the table's declared order, every column of the table that the request references in its select list, filter, `GROUP BY`, `HAVING`, `ORDER BY`, or join conditions, aggregate arguments and every reference of a self-join included; every declared column when the request has no select list, which is how Exasol pushes `SELECT *`; and nothing, as `[]`, when the request references no column of the table, such as for `COUNT(*)`, because Trino sends an empty column set then
<!-- /DELTA:CHANGED -->

<!-- DELTA:NEW -->
### Scenario: OPA decides the columns that a query reads

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and an OPA policy that allows a user a table except for its column `secret`
* *WHEN* the user queries the table
* *THEN* a query that does not read `secret` SHALL return the table's rows, also `SELECT COUNT(*)`, which SHALL return the table's row count
* *AND* a query that reads `secret` in its select list, a filter, a `GROUP BY` key, an `ORDER BY` key, an aggregate argument, or a join condition, or through `SELECT *`, SHALL receive the denial of "A denial by OPA refuses the whole query"
* *AND* a user whom the policy denies the whole table SHALL receive that denial also for `SELECT COUNT(*)`
<!-- /DELTA:NEW -->

<!-- DELTA:CHANGED -->
### Scenario: OPA decides every table before the statement first reads it

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a statement whose pushdown requests have any shape: row scan, single-group aggregate, grouped aggregate, COUNT(DISTINCT), top-N, a qualified fallback wrapper, or a join, a self-join included
* *WHEN* OPA allows the catalog and every table that the statement reads
* *THEN* each pushdown request that reads a table with a column set that no earlier pushdown of the statement on the virtual schema was allowed for that table SHALL send one `AccessCatalog` request and one `SelectFromColumns` request per distinct such table, before it reads the metadata of any of those tables
* *AND* a pushdown request that reads each of its tables with a column set that an earlier pushdown of the statement was allowed for that table SHALL send no request to OPA, and no decision SHALL outlive the statement
* *AND* each request SHALL carry the bearer token of the statement's one catalog session, so the check adds no OAuth2 grant
* *AND* the pushdown SQL SHALL be byte-identical to the SQL that the same request yields with the check off
<!-- /DELTA:CHANGED -->

<!-- DELTA:NEW -->
### Scenario: A later pushdown reuses a decision only for the same column set

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a statement with several pushdown requests over one table, such as the branches of a `UNION ALL`
* *WHEN* OPA has allowed an earlier pushdown of the statement to read a column set of the table, and a later pushdown reads the table
* *THEN* a later pushdown that reads exactly that column set SHALL send no request about the table
* *AND* a later pushdown that reads any other column set, a subset or `[]` included, SHALL send a `SelectFromColumns` request with every column it reads from the table, so OPA judges each column set whole
<!-- /DELTA:NEW -->

<!-- DELTA:CHANGED -->
### Scenario: A denial by OPA refuses the whole query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and a pushdown request over one or more tables
* *WHEN* OPA answers `{"result": false}` for the catalog or for a table
* *THEN* the adapter SHALL refuse the whole query, and MUST NOT read any table's metadata or return any SQL
* *AND* the error SHALL name the Exasol user, the Trino user, and every denied table, and MUST NOT name a table that OPA allows
* *AND* for each denied table, the error SHALL name the columns that its `SelectFromColumns` request asked about, lower-cased as OPA received them, as Trino's denial names the requested columns, or state that the request asked about no column
* *AND* when OPA denies the catalog, the error SHALL name the Trino catalog and count every table that the request checks as denied
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: The OPA policy decides a live Exasol user's query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` over a Lakekeeper warehouse, an OPA policy that allows what the Lakekeeper OPA bridge allows except reading one column of one table, and an Exasol user whose Lakekeeper principal holds a grant on that table and on a second table, and none on a third
* *AND* a CONNECTION identity without a Lakekeeper grant that includes `can_read_assignments`, because the bridge asks Lakekeeper with its own client
* *WHEN* the user queries each table
* *THEN* the query over the second table SHALL return the table's rows, and the query over the third table SHALL receive the denial of "A denial by OPA refuses the whole query"
* *AND* a query over the table with the denied column SHALL receive that denial when it reads that column, and SHALL return the table's rows when it reads only other columns
* *AND* once the grant on the second table is revoked, the same query over it SHALL receive that denial
* *AND* a second Exasol user without a grant who queries the first user's view over the second table SHALL receive that denial under the second user's own Trino user name, because the check maps the user who runs the query and not the owner of the view
<!-- /DELTA:CHANGED -->
