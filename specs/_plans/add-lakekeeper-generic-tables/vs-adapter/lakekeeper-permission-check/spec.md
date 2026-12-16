# Feature: Lakekeeper Permission Check

The adapter refuses a query over a table that the querying Exasol user holds no Lakekeeper grant to read. When the CONNECTION payload of a virtual schema sets `permission_check` to `LAKEKEEPER`, the adapter maps the querying user to a Lakekeeper principal with the payload's `user_mapping` template and asks Lakekeeper whether that principal can read each table before the statement first reads it. Each pushdown request sends at most one batch-check, for the tables that no earlier pushdown of the statement checked. Without that field the adapter contacts no management API. The policy lives in the CONNECTION, so a user who can alter the virtual schema but not its CONNECTION cannot change it.

<!-- DELTA:CHANGED -->
## Background

* `permission_check` and `user_mapping` are fields of the CONNECTION payload, the JSON object in the CONNECTION's password (`connection/connection-credentials`). An absent or empty `permission_check` means off. `LAKEKEEPER`, in any letter case, means on. With the check on, `user_mapping` is required. With the check off, `user_mapping` is ignored.
* The adapter reads the policy with the CONNECTION, on every createVirtualSchema, refresh, and setProperties request and once per statement for its pushdowns, so an `ALTER CONNECTION` applies from the next statement.
* The check works only for a virtual schema of the Iceberg REST or the Lakekeeper catalog kind whose catalog URI ends in `/catalog`, and only against a Lakekeeper server. Lakekeeper reports a missing table the same way as a denied one.
* The check covers every Iceberg REST and Lakekeeper pushdown shape. Creating, refreshing, and altering a virtual schema run no check, so the table listing shows tables that a querying user holds no grant to read.
* To check another identity, the CONNECTION's identity needs a Lakekeeper grant that includes `can_read_assignments` on each checked table, for example `manage_grants` on the warehouse or the namespace.
* `user_mapping` is a template. Its one variable, `user`, holds the querying user's name exactly as Exasol reports it, which is uppercase for an undelimited name. The template's output, without leading and trailing whitespace, is the Lakekeeper user id. The adapter assumes no id format.
* A template may use conditions, lookup tables, filters, and tests, and may span several indented lines, written as `\n` escapes inside the JSON payload. It cannot include other templates. A lookup of a missing value fails the query instead of yielding a partial id, and a template that runs too long is refused.
* A mapped id is refused when it is empty or holds a whitespace or control character.
* A template that does not compile refuses every createVirtualSchema, refresh, setProperties, and pushdown request through the CONNECTION. A template that compiles but fails when it runs, for example through an unknown filter or a missing lookup, refuses each query it is applied to.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog

* *GIVEN* a CONNECTION payload that sets `permission_check` to `LAKEKEEPER` with a `user_mapping` that compiles
* *WHEN* the adapter handles a createVirtualSchema, refresh, or setProperties request, or a pushdown request whose current user `user_mapping` maps
* *THEN* under any catalog kind other than Iceberg REST and Lakekeeper, the adapter SHALL return the error `permission_check = 'LAKEKEEPER' requires the Iceberg REST or the LAKEKEEPER catalog kind` without contacting the catalog
* *AND* under Iceberg REST, the adapter SHALL reject a catalog URI that does not end in `/catalog` before any catalog request, with an error that names the URI and states that the check needs a catalog URI ending in `/catalog`
* *AND* a createVirtualSchema, refresh, or setProperties request that passes both checks SHALL list the namespace as it does with the check off, and MUST NOT send any management API request
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: One batch-check per pushdown decides every table that no earlier pushdown of the statement checked

* *GIVEN* a virtual schema with the check on over a Lakekeeper catalog, and a statement whose pushdown requests have any shape: row scan, single-group aggregate, grouped aggregate, COUNT(DISTINCT), top-N, a qualified fallback wrapper, or an inner join, a self-join included, over Iceberg tables and the generic tables of `vs-adapter/lakekeeper-generic-tables`
* *WHEN* Lakekeeper allows every table that the statement reads
* *THEN* each pushdown request SHALL send at most one batch-check to the management API, with one `read_data` check per distinct table of the request that no earlier pushdown of the statement on the virtual schema checked, before it reads the metadata of any of those tables
* *AND* the check of a table whose identifier note carries a `generic` member SHALL be a `generic-table` operation and every other check a `table` operation, both with the action `read_data`, so one batch-check covers a join of a generic table with an Iceberg table, and a denied generic table refuses the query as a denied Iceberg table does
* *AND* a pushdown request whose tables earlier pushdowns of the statement all checked SHALL send no batch-check
* *AND* the pushdown SQL SHALL be byte-identical to the SQL that the same request yields with the check off
* *AND* the adapter SHALL NOT read any table that no batch-check of the statement covered, so a later pushdown of the statement that reads a further table checks it first
<!-- /DELTA:CHANGED -->
