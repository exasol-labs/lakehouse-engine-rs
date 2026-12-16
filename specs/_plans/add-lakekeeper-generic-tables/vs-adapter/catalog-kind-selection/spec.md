<!-- DELTA:CHANGED -->
# Feature: Catalog Kind Selection

The adapter reads the `CATALOG_KIND` virtual-schema property to choose the catalog kind: Iceberg REST, Lakekeeper, native Unity Catalog, direct storage, or native AWS Glue. It then builds the matching catalog client, and every createVirtualSchema listing runs through the shared `CatalogClient` trait. An absent property selects Iceberg REST.
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
## Background

* `CATALOG_KIND` is a plain VS property of the createVirtualSchema request, not a field in the CONNECTION password JSON. Its value is compared case-insensitively.
* The accepted values are `UNITY_CATALOG`, `DIRECT_STORAGE`, `GLUE`, and `LAKEKEEPER`. `ICEBERG_REST` is not accepted, because Iceberg REST is selected by leaving the property absent.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: An unrecognized CATALOG_KIND value is rejected with a clear error

* *GIVEN* a createVirtualSchema request whose plain VS properties include `CATALOG_KIND` set to a value that names none of the Unity Catalog kind, the direct-storage kind, the Glue kind, and the Lakekeeper kind
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL return an error naming the unrecognized value and every accepted choice: absent for Iceberg REST, `UNITY_CATALOG`, `DIRECT_STORAGE`, `GLUE`, and `LAKEKEEPER`
* *AND* the error SHALL state that the Iceberg REST kind is selected by leaving `CATALOG_KIND` absent, so an operator who reads the error learns why the literal `ICEBERG_REST` is rejected rather than retrying it
* *AND* the adapter SHALL resolve the kind BEFORE it reads the CONNECTION, on createVirtualSchema and pushdown requests alike, so an unrecognized value fails without a connect-back round trip
* *AND* the adapter MUST NOT fall back to a default catalog kind, because silently defaulting an unrecognized kind would resolve a misconfigured virtual schema against the wrong catalog
* *AND* the error message MUST NOT contain any credential value
<!-- /DELTA:CHANGED -->

<!-- DELTA:NEW -->
### Scenario: CATALOG_KIND naming Lakekeeper resolves the Lakekeeper kind

* *GIVEN* a createVirtualSchema or pushdown request whose plain VS properties include `CATALOG_KIND` set to `LAKEKEEPER` in any letter case
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL resolve the Lakekeeper kind and construct the Lakekeeper catalog client, which serves the namespace's Iceberg tables as the Iceberg REST client does and adds its generic tables per `vs-adapter/lakekeeper-generic-tables`, and SHALL run the SAME listing pipeline it runs for the other kinds
* *AND* the adapter SHALL validate the CONNECTION as it validates an Iceberg REST CONNECTION, so the same fields are required, accepted, and rejected
* *AND* the adapter SHALL reject a catalog URI that does not end in `/catalog` before any catalog request, with an error that names the URI and states that the `LAKEKEEPER` catalog kind needs a catalog URI ending in `/catalog`
<!-- /DELTA:NEW -->

<!-- DELTA:CHANGED -->
### Scenario: A Unity Catalog or Glue table is planned by the format its catalog reports

* *GIVEN* a pushdown request over a table of a Unity Catalog or Glue virtual schema, or over a generic table of a Lakekeeper virtual schema
* *WHEN* the adapter loads the table
* *THEN* the format that the catalog's table answer reports SHALL select the plan: under Unity Catalog, the Delta tag plans a Delta scan and the Parquet tag plans the Unity Parquet scan of `unity-catalog/unity-parquet-table-planning`; under Glue, the Iceberg tag plans an Iceberg scan from the table's metadata file and the Parquet tag plans the Hive Parquet scan of `glue/glue-table-planning`; under Lakekeeper, a generic table's Delta tag plans a Delta scan and its Parquet tag plans the directory scan of `direct-storage/direct-storage-table-planning`, and an Iceberg table plans as under Iceberg REST
<!-- /DELTA:CHANGED -->
