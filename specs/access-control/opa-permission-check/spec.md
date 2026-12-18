# Feature: OPA Permission Check

The adapter enforces the access policies that a Trino deployment keeps in Open Policy Agent (OPA), without a change to the policy. When the CONNECTION payload of a virtual schema sets `permission_check` to `OPA_TRINO`, the adapter maps the querying Exasol user to a Trino user and asks OPA, with the authorization input that Trino sends for reading a table, whether that user may read the columns that the query reads from each table before the statement first reads them. The whole query is refused unless OPA allows every table. With `opa_row_filters_uri` set, the adapter also applies the policy's row filters (`access-control/opa-row-filters`).

## Background

* `permission_check`, `opa_policy_uri`, `opa_row_filters_uri`, `opa_trino_catalog`, and `user_mapping` are fields of the CONNECTION payload (`connection/connection-credentials`). `OPA_TRINO` matches in any letter case. An empty field counts as absent.
* `opa_policy_uri` is the address of one OPA decision, such as `https://opa.internal:8181/v1/data/trino/allow`. `opa_trino_catalog` is the Trino catalog name that the policy knows the warehouse by, and defaults to the CONNECTION's `warehouse`.
* `user_mapping` follows the template rules of `access-control/lakekeeper-permission-check`. Its output is the Trino user name, so it carries no `oidc~` prefix: the Lakekeeper OPA bridge adds that prefix itself.
* OPA answers HTTP 200 with `{"result": true}` or `{"result": false}`, and HTTP 200 with `{}` when the address names no decision.
* Lakekeeper decides a generic table (`catalog/lakekeeper-generic-tables`) only under its `generic-table` operation and denies it under `table`. The Lakekeeper OPA bridge, as of v0.15.3, asks only about `table`, so it denies every generic table unless a rule at its `allow_managed` extension point asks about `generic-table`.
* Creating, refreshing, and altering a virtual schema validate the fields and ask OPA nothing, so the table listing shows tables that a querying user may not read.

## Scenarios

### Scenario: Unusable OPA fields are rejected before any request

* *GIVEN* a CONNECTION payload that sets `permission_check` to `OPA_TRINO` and has one defect: an absent `opa_policy_uri`, one that is not an absolute `http` or `https` URL, or one that holds user information; an `opa_row_filters_uri` that is not an absolute `http` or `https` URL or that holds user information; an `opa_policy_uri`, `opa_row_filters_uri`, or `opa_trino_catalog` that is not a JSON string; an absent `user_mapping` or one that does not compile; or neither a `token` nor a `client_id` and `client_secret` pair
* *WHEN* the adapter handles a createVirtualSchema, refresh, setProperties, or pushdown request through that CONNECTION
* *THEN* the adapter SHALL return an error that names the CONNECTION and the field at fault, without contacting OPA, AWS STS, or the catalog, and MUST NOT fall back to running with the check off
* *AND* under any catalog kind other than Iceberg REST and Lakekeeper, the adapter SHALL return the error `permission_check = 'OPA_TRINO' requires the Iceberg REST or the LAKEKEEPER catalog kind` in the same way
* *AND* under Iceberg REST, the adapter SHALL accept a catalog URI that does not end in `/catalog`, because it contacts no Lakekeeper management API
* *AND* no error message SHALL contain a credential value

### Scenario: OPA fields without OPA_TRINO have no effect

* *GIVEN* a virtual schema whose CONNECTION payload holds string values in `opa_policy_uri`, `opa_row_filters_uri`, and `opa_trino_catalog`, and whose `permission_check` is absent, empty, or `LAKEKEEPER`
* *WHEN* the adapter handles a createVirtualSchema, refresh, setProperties, or pushdown request
* *THEN* the adapter MUST NOT contact OPA and SHALL NOT validate either address
* *AND* the request SHALL behave as it does through a CONNECTION whose payload omits all three fields

### Scenario: A user that user_mapping cannot map to a Trino user is refused before any request

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`
* *WHEN* a pushdown request arrives whose current user is absent or empty, or that `user_mapping` cannot map
* *THEN* the adapter SHALL refuse the query without contacting OPA, AWS STS, or the catalog
* *AND* the error SHALL name the user, or state that the request names none, and SHALL state why `user_mapping` cannot map it to a Trino user

### Scenario: The adapter sends Trino's authorization input for reading a table

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a pushdown request of a user that `user_mapping` maps to `alice@corp.net` over the catalog table `Sales.EU.Orders`, whose declared columns are `Id`, `Region`, and `Secret`, and the request reads `Id` and `Region`
* *WHEN* the adapter asks OPA whether the user may read the table
* *THEN* the adapter SHALL POST `{"input": {"context": {"identity": {"user": "alice@corp.net", "groups": []}}, "action": {"operation": "AccessCatalog", "resource": {"catalog": {"name": "<Trino catalog>"}}}}}` to `opa_policy_uri`
* *AND* the adapter SHALL POST the same `context` with the operation `SelectFromColumns` and the resource `{"table": {"catalogName": "<Trino catalog>", "schemaName": "sales.eu", "tableName": "orders", "columns": ["id", "region"]}}`
* *AND* the adapter SHALL lower-case the schema, table, and column names, because Trino does and a policy compares them by letter case, and SHALL send the Trino catalog name exactly as configured
* *AND* `columns` SHALL hold, once each and in the table's declared order, every column of the table that the request references in its select list, filter, `GROUP BY`, `HAVING`, `ORDER BY`, or join conditions, aggregate arguments and every reference of a self-join included; every declared column when the request has no select list, which is how Exasol pushes `SELECT *`; every column of the table's row filters (`access-control/opa-row-filters`); and nothing, as `[]`, when the request references no column of the table and no row filter applies, such as for `COUNT(*)`, because Trino sends an empty column set then

### Scenario: OPA decides Iceberg and generic tables under the Lakekeeper kind

* *GIVEN* a virtual schema of the `LAKEKEEPER` catalog kind with `permission_check` set to `OPA_TRINO`, over an Iceberg table and a Delta generic table, and an Exasol user whose Lakekeeper principal may read both
* *WHEN* the user queries each table
* *THEN* the adapter SHALL ask OPA about the generic table with the same `SelectFromColumns` input as about an Iceberg table, and SHALL NOT ask Lakekeeper itself
* *AND* under the bridge's decision with an `allow_managed` rule that allows reads that Lakekeeper grants under `generic-table`, both queries SHALL return the table's rows, and the same queries of a user without the grant SHALL receive the denial of "A denial by OPA refuses the whole query" in `access-control/opa-permission-decisions`
