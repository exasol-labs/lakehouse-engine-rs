# Feature: Catalog Kind Selection

The adapter reads the `CATALOG_KIND` virtual-schema property to choose the catalog kind: Iceberg REST, Lakekeeper, native Unity Catalog, direct storage, or native AWS Glue. It then builds the matching catalog client, and every createVirtualSchema listing runs through the shared `CatalogClient` trait. An absent property selects Iceberg REST.

## Background

* `CATALOG_KIND` is a plain VS property of the createVirtualSchema request, not a field in the CONNECTION password JSON. Its value is compared case-insensitively.
* The accepted values are `UNITY_CATALOG`, `DIRECT_STORAGE`, `GLUE`, and `LAKEKEEPER`. `ICEBERG_REST` is not accepted, because Iceberg REST is selected by leaving the property absent.

## Scenarios

### Scenario: Absent CATALOG_KIND resolves the Iceberg REST catalog kind

* *GIVEN* a createVirtualSchema or pushdown request whose plain VS properties do not include `CATALOG_KIND`
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL select the Iceberg REST catalog kind and MUST NOT read `CATALOG_KIND` from the CONNECTION password JSON
* *AND* enumerating a namespace SHALL cost ONE OAuth2 grant under the client-credentials mode and ZERO under the no-auth and static-token modes, even for an empty namespace (see `catalog/pushdown-catalog-session`). A virtual schema over an empty namespace whose credentials would fail a grant therefore succeeds ONLY in the no-auth and static-token modes
* *AND* an Iceberg REST pushdown SHALL plan files from the Iceberg table metadata that the table's `loadTable` GET returns

### Scenario: CATALOG_KIND naming Unity Catalog resolves the native Unity Catalog kind

* *GIVEN* a createVirtualSchema request whose plain VS properties include `CATALOG_KIND` set to `UNITY_CATALOG` in any letter case
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL resolve `CatalogKind::UnityCatalogNative`
* *AND* the adapter SHALL construct the native Unity Catalog client rather than the Iceberg REST client, and SHALL then run the SAME listing pipeline it runs for the Iceberg REST kind
* *AND* the adapter SHALL compare the property value case-insensitively, so `unity_catalog`, `Unity_Catalog`, and `UNITY_CATALOG` all resolve the same kind

### Scenario: Iceberg REST validation is unchanged under the default catalog kind

* *GIVEN* a createVirtualSchema request resolving `CatalogKind::IcebergRest` through an absent `CATALOG_KIND`, whose CONNECTION JSON password omits `warehouse`
* *WHEN* the adapter resolves and validates the connection under the Iceberg REST kind
* *THEN* the adapter SHALL return the same missing-`warehouse` error it returned before this feature, so the Iceberg REST credential contract is unchanged
* *AND* every Iceberg REST validation rule, the Azure/S3 mutual exclusion, the Azure-shape rules, the SigV4-versus-catalog-auth exclusion, the SigV4 required-fields rule, and the OAuth2 completeness rule, SHALL apply exactly as before

### Scenario: An unrecognized CATALOG_KIND value is rejected with a clear error

* *GIVEN* a createVirtualSchema request whose plain VS properties include `CATALOG_KIND` set to a value that names none of the Unity Catalog kind, the direct-storage kind, the Glue kind, and the Lakekeeper kind
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL return an error naming the unrecognized value and every accepted choice: absent for Iceberg REST, `UNITY_CATALOG`, `DIRECT_STORAGE`, `GLUE`, and `LAKEKEEPER`
* *AND* the error SHALL state that the Iceberg REST kind is selected by leaving `CATALOG_KIND` absent, so an operator who reads the error learns why the literal `ICEBERG_REST` is rejected rather than retrying it
* *AND* the adapter SHALL resolve the kind BEFORE it reads the CONNECTION, on createVirtualSchema and pushdown requests alike, so an unrecognized value fails without a connect-back round trip
* *AND* the adapter MUST NOT fall back to a default catalog kind, because silently defaulting an unrecognized kind would resolve a misconfigured virtual schema against the wrong catalog
* *AND* the error message MUST NOT contain any credential value

### Scenario: CATALOG_KIND naming direct storage resolves the direct-storage kind

* *GIVEN* a createVirtualSchema or pushdown request whose plain VS properties include `CATALOG_KIND` set to `DIRECT_STORAGE` in any letter case
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL resolve `CatalogKind::DirectStorage`
* *AND* the adapter SHALL construct the direct-storage catalog client rather than the Iceberg REST or the native Unity Catalog client, and SHALL then run the SAME listing pipeline it runs for the other kinds
* *AND* the adapter SHALL compare the property value case-insensitively, so `direct_storage`, `Direct_Storage`, and `DIRECT_STORAGE` all resolve the same kind
* *AND* the resolution SHALL contact no catalog service, because this kind has none: the client reads the object store named by the CONNECTION address directly

### Scenario: CATALOG_KIND naming Glue resolves the native Glue kind

* *GIVEN* a createVirtualSchema or pushdown request whose plain VS properties include `CATALOG_KIND` set to `GLUE` in any letter case
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL resolve `CatalogKind::Glue`
* *AND* the adapter SHALL construct the Glue catalog client and SHALL run the SAME listing pipeline it runs for the other kinds

### Scenario: CATALOG_KIND naming Lakekeeper resolves the Lakekeeper kind

* *GIVEN* a createVirtualSchema or pushdown request whose plain VS properties include `CATALOG_KIND` set to `LAKEKEEPER` in any letter case
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL resolve the Lakekeeper kind and construct the Lakekeeper catalog client, which serves the namespace's Iceberg tables as the Iceberg REST client does and adds its generic tables per `catalog/lakekeeper-generic-tables`, and SHALL run the SAME listing pipeline it runs for the other kinds
* *AND* the adapter SHALL validate the CONNECTION as it validates an Iceberg REST CONNECTION, so the same fields are required, accepted, and rejected
* *AND* the adapter SHALL reject a catalog URI that does not end in `/catalog` before any catalog request, with an error that names the URI and states that the `LAKEKEEPER` catalog kind needs a catalog URI ending in `/catalog`
