# Feature: Lakekeeper Permission Decisions

With the Lakekeeper permission check on, each pushdown sends one batch-check for the querying user's mapped principal, covering the tables that no earlier pushdown of the statement checked. A denied table, or a failed check, refuses the whole query.

## Background

* `access-control/lakekeeper-permission-check` turns the check on and maps the querying user to a Lakekeeper principal. Lakekeeper reports a missing table the same way as a denied one.
* The check covers every Iceberg REST and Lakekeeper pushdown shape. Creating, refreshing, and altering a virtual schema run no check, so the table listing shows tables that a querying user holds no grant to read.
* To check another identity, the CONNECTION's identity needs a Lakekeeper grant that includes `can_read_assignments` on each checked table, for example `manage_grants` on the warehouse or the namespace.

## Scenarios

### Scenario: One batch-check per pushdown decides every table that no earlier pushdown of the statement checked

* *GIVEN* a virtual schema with the check on over a Lakekeeper catalog, and a statement whose pushdown requests have any shape: row scan, single-group aggregate, grouped aggregate, COUNT(DISTINCT), top-N, a qualified fallback wrapper, or an inner join, a self-join included, over Iceberg tables and the generic tables of `catalog/lakekeeper-generic-tables`
* *WHEN* Lakekeeper allows every table that the statement reads
* *THEN* each pushdown request SHALL send at most one batch-check to the management API, with one `read_data` check per distinct table of the request that no earlier pushdown of the statement on the virtual schema checked, before it reads the metadata of any of those tables
* *AND* the check of a table whose identifier note carries a `format` member other than `iceberg` SHALL be a `generic-table` operation and every other check a `table` operation, both with the action `read_data`, so one batch-check covers a join of a generic table with an Iceberg table, and a denied generic table refuses the query as a denied Iceberg table does
* *AND* a pushdown request whose tables earlier pushdowns of the statement all checked SHALL send no batch-check
* *AND* the pushdown SQL SHALL be byte-identical to the SQL that the same request yields with the check off
* *AND* the adapter SHALL NOT read any table that no batch-check of the statement covered, so a later pushdown of the statement that reads a further table checks it first

### Scenario: A denied table refuses the whole query

* *GIVEN* a virtual schema with the check on and a pushdown request over one or more tables
* *WHEN* Lakekeeper answers `allowed: false` for a checked table, as it does for a denied or a missing table
* *THEN* the adapter SHALL refuse the whole query, and MUST NOT read any table's metadata or return any SQL
* *AND* the error SHALL name the Exasol user, the principal, and every denied table, MUST NOT name a table that Lakekeeper allows, and SHALL state that only a Lakekeeper grant naming that principal authorizes the user

### Scenario: A failed batch-check refuses the query with an error that names the cause

* *GIVEN* a virtual schema with the check on and a pushdown request
* *WHEN* the batch-check cannot be sent, answers a non-2xx status, or answers a body that is not a batch-check answer
* *THEN* the adapter SHALL refuse the query and MUST NOT read any table's metadata, so an answer that it cannot read never counts as allowed
* *AND* the error SHALL name the batch-check URL, the HTTP status, if any, and the redacted answer body, if any, and, except for a 403 `CannotInspectPermissions`, SHALL state that the check needs a Lakekeeper server as the catalog
* *AND* for a 403 `CannotInspectPermissions` the error SHALL state that the CONNECTION's identity needs a grant that includes `can_read_assignments`, such as `manage_grants` on the warehouse or the namespace
* *AND* no error SHALL contain the CONNECTION's `token`, `client_id`, `client_secret`, `oauth2_server_uri`, or `scope`, or the session's bearer token, even when the answer body echoes them

### Scenario: Grants on the mapped principal decide a live Exasol user's query

* *GIVEN* a virtual schema with the check on over a Lakekeeper-managed table, whose CONNECTION payload holds a `user_mapping` of three lines with a tab and double quotes, written as JSON escapes, and three Exasol users that may query the virtual schema: one whose mapped principal holds a Lakekeeper grant on the table, one whose principal holds a grant on another table only, and one whose principal Lakekeeper has never seen
* *WHEN* each user runs the same `SELECT` over the table
* *THEN* the user with the grant SHALL receive the table's rows, and each other user SHALL receive the denial of "A denied table refuses the whole query", although the user with the grant ran the identical statement first
* *AND* every check SHALL name the principal that the unescaped template yields for the user

### Scenario: A table that the user cannot read stays listed and is refused at query time

* *GIVEN* a virtual schema with the check on, and a user that may query it whose mapped principal holds no grant on one of its tables
* *WHEN* the user reads the virtual schema's table and column listing and queries that table, once after the virtual schema is created and once after it is refreshed
* *THEN* the listing SHALL show the user that table and its columns
* *AND* the user's query SHALL receive the denial of "A denied table refuses the whole query"
