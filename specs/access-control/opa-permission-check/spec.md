# Feature: OPA Permission Check

The adapter enforces the access policies that a Trino deployment keeps in Open Policy Agent (OPA), without a change to the policy. When the CONNECTION payload of a virtual schema sets `permission_check` to `OPA_TRINO`, the adapter maps the querying Exasol user to a Trino user and asks OPA, with the authorization input that Trino sends for reading a table, whether that user may read each table before the statement first reads it. The whole query is refused unless OPA allows every table.

## Background

* `permission_check`, `opa_policy_uri`, `opa_trino_catalog`, and `user_mapping` are fields of the CONNECTION payload (`connection/connection-credentials`). `OPA_TRINO` matches in any letter case. An empty field counts as absent.
* `opa_policy_uri` is the address of one OPA decision, such as `https://opa.internal:8181/v1/data/trino/allow`. `opa_trino_catalog` is the Trino catalog name that the policy knows the warehouse by, and defaults to the CONNECTION's `warehouse`.
* `user_mapping` follows the template rules of `access-control/lakekeeper-permission-check`. Its output is the Trino user name, so it carries no `oidc~` prefix: the Lakekeeper OPA bridge adds that prefix itself.
* OPA answers HTTP 200 with `{"result": true}` or `{"result": false}`, and HTTP 200 with `{}` when the address names no decision.
* Lakekeeper decides a generic table (`catalog/lakekeeper-generic-tables`) only under its `generic-table` operation and denies it under `table`. The Lakekeeper OPA bridge, as of v0.15.3, asks only about `table`, so it denies every generic table unless a policy rule asks about `generic-table`.
* Creating, refreshing, and altering a virtual schema validate the fields and ask OPA nothing, so the table listing shows tables that a querying user may not read.

## Scenarios

### Scenario: Unusable OPA fields are rejected before any request

* *GIVEN* a CONNECTION payload that sets `permission_check` to `OPA_TRINO` and has one defect: an absent `opa_policy_uri`, one that is not an absolute `http` or `https` URL, or one that holds user information; an `opa_policy_uri` or `opa_trino_catalog` that is not a JSON string; an absent `user_mapping` or one that does not compile; or neither a `token` nor a `client_id` and `client_secret` pair
* *WHEN* the adapter handles a createVirtualSchema, refresh, setProperties, or pushdown request through that CONNECTION
* *THEN* the adapter SHALL return an error that names the CONNECTION and the field at fault, without contacting OPA, AWS STS, or the catalog, and MUST NOT fall back to running with the check off
* *AND* under any catalog kind other than Iceberg REST and Lakekeeper, the adapter SHALL return the error `permission_check = 'OPA_TRINO' requires the Iceberg REST or the LAKEKEEPER catalog kind` in the same way
* *AND* under Iceberg REST, the adapter SHALL accept a catalog URI that does not end in `/catalog`, because it contacts no Lakekeeper management API
* *AND* no error message SHALL contain a credential value

### Scenario: OPA fields without OPA_TRINO have no effect

* *GIVEN* a virtual schema whose CONNECTION payload holds string values in `opa_policy_uri` and `opa_trino_catalog`, and whose `permission_check` is absent, empty, or `LAKEKEEPER`
* *WHEN* the adapter handles a createVirtualSchema, refresh, setProperties, or pushdown request
* *THEN* the adapter MUST NOT contact OPA and SHALL NOT validate the address
* *AND* the request SHALL behave as it does through a CONNECTION whose payload omits both fields

### Scenario: A user that user_mapping cannot map to a Trino user is refused before any request

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`
* *WHEN* a pushdown request arrives whose current user is absent or empty, or that `user_mapping` cannot map
* *THEN* the adapter SHALL refuse the query without contacting OPA, AWS STS, or the catalog
* *AND* the error SHALL name the user, or state that the request names none, and SHALL state why `user_mapping` cannot map it to a Trino user

### Scenario: The adapter sends Trino's authorization input for reading a table

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a pushdown request of a user that `user_mapping` maps to `alice@corp.net` over the catalog table `Sales.EU.Orders`, whose declared columns are `Id` and `Secret`
* *WHEN* the adapter asks OPA whether the user may read the table
* *THEN* the adapter SHALL POST `{"input": {"context": {"identity": {"user": "alice@corp.net", "groups": []}}, "action": {"operation": "AccessCatalog", "resource": {"catalog": {"name": "<Trino catalog>"}}}}}` to `opa_policy_uri`
* *AND* the adapter SHALL POST the same `context` with the operation `SelectFromColumns` and the resource `{"table": {"catalogName": "<Trino catalog>", "schemaName": "sales.eu", "tableName": "orders", "columns": ["id", "secret"]}}`
* *AND* the adapter SHALL lower-case the schema, table, and column names, because Trino does and a policy compares them by letter case, and SHALL send the Trino catalog name exactly as configured
* *AND* `columns` SHALL hold every column that the virtual table declares, a refused column included, whatever columns the query reads

### Scenario: OPA decides every table before the statement first reads it

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a statement whose pushdown requests have any shape: row scan, single-group aggregate, grouped aggregate, COUNT(DISTINCT), top-N, a qualified fallback wrapper, or a join, a self-join included
* *WHEN* OPA allows the catalog and every table that the statement reads
* *THEN* each pushdown request that reads a table no earlier pushdown of the statement on the virtual schema checked SHALL send one `AccessCatalog` request and one `SelectFromColumns` request per distinct such table, before it reads the metadata of any of those tables
* *AND* a pushdown request whose tables earlier pushdowns of the statement all checked SHALL send no request to OPA, and no decision SHALL outlive the statement
* *AND* each request SHALL carry the bearer token of the statement's one catalog session, so the check adds no OAuth2 grant
* *AND* the pushdown SQL SHALL be byte-identical to the SQL that the same request yields with the check off

### Scenario: OPA decides Iceberg and generic tables under the Lakekeeper kind

* *GIVEN* a virtual schema of the `LAKEKEEPER` catalog kind with `permission_check` set to `OPA_TRINO`, over an Iceberg table and a Delta generic table, and an Exasol user whose Lakekeeper principal may read both
* *WHEN* the user queries each table
* *THEN* the adapter SHALL ask OPA about the generic table with the same `SelectFromColumns` input as about an Iceberg table, and SHALL NOT ask Lakekeeper itself
* *AND* under a policy that allows what the bridge allows and reads that Lakekeeper grants under `generic-table`, both queries SHALL return the table's rows, and the same queries of a user without the grant SHALL receive the denial of "A denial by OPA refuses the whole query"
* *AND* under the bridge's own policy, the query over the Iceberg table SHALL return the table's rows, and the query over the generic table SHALL receive that denial

### Scenario: A denial by OPA refuses the whole query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and a pushdown request over one or more tables
* *WHEN* OPA answers `{"result": false}` for the catalog or for a table
* *THEN* the adapter SHALL refuse the whole query, and MUST NOT read any table's metadata or return any SQL
* *AND* the error SHALL name the Exasol user, the Trino user, and every denied table, and MUST NOT name a table that OPA allows
* *AND* when OPA denies the catalog, the error SHALL name the Trino catalog and count every table that the request checks as denied
* *AND* the error SHALL state that one denied column denies the whole table, even when the query does not read that column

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
* *AND* every query over the table with the denied column SHALL receive that denial, also one that reads only other columns, which is stricter than Trino (#751)
* *AND* once the grant on the second table is revoked, the same query over it SHALL receive that denial
* *AND* a second Exasol user without a grant who queries the first user's view over the second table SHALL receive that denial under the second user's own Trino user name, because the check maps the user who runs the query and not the owner of the view
