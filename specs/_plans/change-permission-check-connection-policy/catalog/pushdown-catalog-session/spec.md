# Feature: Pushdown Catalog HTTP Session

The adapter authenticates to an Iceberg REST catalog once per statement and virtual schema and takes the catalog prefix from the schema's `CATALOG_PREFIX` note, and every `loadTable` GET of that statement's pushdown requests carries that token and that prefix over one connection pool. A statement over N tables therefore runs one OAuth2 grant, no `/v1/config` lookup, and one connection pool. `file-planning/pushdown-statement-state` states the statement scope.

## Background

* The catalog-auth token is catalog-scoped, so the session obtains it once per statement and virtual schema. The prefix changes only when the CONNECTION names another catalog or warehouse, so createVirtualSchema, refresh, and setProperties look it up and record it as `CATALOG_PREFIX` (`vs-properties/create-virtual-schema-adapter-notes`), and every pushdown reuses it. The `loadTable` GET stays per-table because each response carries that table's own vended storage credentials.
* Scoped exception to the Iceberg REST OpenAPI `getConfig`: "All REST clients should first call this route to get catalog configuration properties from the server". The adapter calls it when it writes the schema metadata and treats that as the client's startup. After an `ALTER CONNECTION` to another catalog or warehouse, the user runs `ALTER VIRTUAL SCHEMA ... REFRESH`.
* A `CatalogSession` is valid for one `(catalog_uri, warehouse)` tuple. Join legs override only `CatalogProps.table`.
* The session holds the live OAuth2 bearer token in its auth strategy, and renews it before it expires (`catalog/rest-catalog-oauth-auth`), so one more grant runs for each token that reaches its renewal point. Redaction at the `loadTable` error site strips both the static catalog-auth secrets and the bearer token the failed request carried.
* The adapter validates every involved-table identifier before its first catalog request. A malformed identifier issues no catalog HTTP request.
* The scan spec's `storage` value is the only part of the scan-driving SQL that depends on how the credential is delivered. `storage-access/scan-spec-credential-reference` encodes it as a connection reference or as a sealed envelope over the backend's encoding. Each table's own vended keys still land in that table's storage block, field for field, before sealing. `storage-access/pushdown-planning-cloud-credentials` owns that gate.
* `IcebergRestCatalogClient` in `lakehouse-catalog`, behind the shared `CatalogClient` trait, runs the namespace enumeration for `createVirtualSchema` and the pushdown loads. It resolves its one `CatalogSession` at its first catalog request. That session serves a `createVirtualSchema` request's namespace listing and every `loadTable` GET of a statement's pushdowns, so a `createVirtualSchema`, `refresh`, or `setProperties` request runs one OAuth2 grant and one `/v1/config` lookup, and a statement's pushdowns run one OAuth2 grant and none. `architecture.md` states the crate boundary.
* Related features: `catalog/rest-catalog-oauth-auth` (the three auth modes), `connection/connection-credentials-catalog-auth`, and `file-planning/pushdown-statement-state` (what a statement keeps).
* The Iceberg REST `listTables` response carries only table identifiers and a next-page token (`ListTablesResponse` in `iceberg-catalog-rest`).

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: The Lakekeeper permission check reuses the statement's one catalog session

* *GIVEN* a single-table or an N-table join pushdown request under OAuth2 client-credentials catalog auth, on a virtual schema whose CONNECTION payload sets `permission_check` to `LAKEKEEPER` and whose Lakekeeper answer allows every table
* *WHEN* the adapter checks permissions and resolves every table's file list
* *THEN* the OAuth2 grant SHALL run at most once for the statement and the adapter SHALL send no `/v1/config` request, as with the check off
* *AND* the batch-check SHALL carry the bearer token that the session holds at that moment, as the Background states
* *AND* a request that reads a table that no earlier pushdown of the statement checked SHALL add exactly one request, the batch-check, after the session resolves and before the first `loadTable` GET of those tables, and SHALL leave every other request of "Single-table pushdown builds one catalog session and reuses it" and "N-table join reuses one session across all legs" unchanged
* *AND* a request whose tables earlier pushdowns of the statement all checked SHALL add no request
<!-- /DELTA:CHANGED -->
