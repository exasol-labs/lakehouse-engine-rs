<!-- DELTA:CHANGED -->
# Feature: OPA Permission Decisions

With the OPA permission check on, each pushdown asks OPA whether the querying user's Trino user may read the columns it reads from each table, together with the columns of the table's row filters, unless an earlier pushdown of the statement was allowed that exact column set for that table. A denied table, or a request without a boolean decision, refuses the whole query.
<!-- /DELTA:CHANGED -->

## Background

* `access-control/opa-permission-check` turns the check on, maps the querying user to a Trino user, and fixes the authorization input that the adapter sends to OPA.
* OPA answers HTTP 200 with `{"result": true}` or `{"result": false}`, and HTTP 200 with `{}` when the address names no decision.
* Creating, refreshing, and altering a virtual schema ask OPA nothing, so the table listing shows tables that a querying user may not read.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: OPA decides every table before the statement first reads it

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO`, and a statement whose pushdown requests have any shape: row scan, single-group aggregate, grouped aggregate, COUNT(DISTINCT), top-N, a qualified fallback wrapper, or a join, a self-join included
* *WHEN* OPA allows the catalog and every table that the statement reads
* *THEN* each pushdown request that reads a table with a column set that no earlier pushdown of the statement on the virtual schema was allowed for that table SHALL send one `AccessCatalog` request and one `SelectFromColumns` request per distinct such table, before it reads the metadata of any of those tables
* *AND* a pushdown request that reads each of its tables with a column set that an earlier pushdown of the statement was allowed for that table SHALL send no request to OPA, and no decision SHALL outlive the statement
* *AND* each request SHALL carry the bearer token of the statement's one catalog session, so the check adds no OAuth2 grant
* *AND* when no row filter applies to any of its tables (`access-control/opa-row-filters`), the pushdown SQL SHALL be byte-identical to the SQL that the same request yields with the check off
<!-- /DELTA:CHANGED -->
