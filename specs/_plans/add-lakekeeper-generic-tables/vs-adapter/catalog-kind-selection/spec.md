# Feature: Catalog Kind Selection

The adapter reads the `CATALOG_KIND` virtual-schema property to choose the catalog kind: Iceberg REST, native Unity Catalog, direct storage, or native AWS Glue. It then builds the matching catalog client, and every createVirtualSchema listing runs through the shared `CatalogClient` trait. An absent property selects Iceberg REST.

## Background

* `CATALOG_KIND` is a plain VS property of the createVirtualSchema request, not a field in the CONNECTION password JSON. Its value is compared case-insensitively.
* The accepted values are `UNITY_CATALOG`, `DIRECT_STORAGE`, and `GLUE`. `ICEBERG_REST` is not accepted, because Iceberg REST is selected by leaving the property absent.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: Absent CATALOG_KIND resolves the Iceberg REST catalog kind

* *GIVEN* a createVirtualSchema or pushdown request whose plain VS properties do not include `CATALOG_KIND`
* *WHEN* the adapter resolves the catalog kind
* *THEN* the adapter SHALL select the Iceberg REST catalog kind and MUST NOT read `CATALOG_KIND` from the CONNECTION password JSON
* *AND* enumerating a namespace SHALL cost ONE OAuth2 grant under the client-credentials mode and ZERO under the no-auth and static-token modes, even for an empty namespace (see `catalog/pushdown-catalog-session`). A virtual schema over an empty namespace whose credentials would fail a grant therefore succeeds ONLY in the no-auth and static-token modes
* *AND* an Iceberg REST pushdown SHALL plan files from the Iceberg table metadata that the table's `loadTable` GET returns, for every table whose identifier note carries no `generic` member, and SHALL plan a Lakekeeper generic table per `vs-adapter/lakekeeper-generic-tables`
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: A Unity Catalog or Glue table is planned by the format its catalog reports

* *GIVEN* a pushdown request over a table of a Unity Catalog or Glue virtual schema, or over a Lakekeeper generic table of an Iceberg REST virtual schema with `GENERIC_TABLES = 'TRUE'`
* *WHEN* the adapter loads the table
* *THEN* the format that the catalog's table answer reports SHALL select the plan: under Unity Catalog, the Delta tag plans a Delta scan and the Parquet tag plans the Unity Parquet scan of `unity-catalog/unity-parquet-table-planning`; under Glue, the Iceberg tag plans an Iceberg scan from the table's metadata file and the Parquet tag plans the Hive Parquet scan of `glue/glue-table-planning`; for a Lakekeeper generic table, the Delta tag plans a Delta scan and the Parquet tag plans the directory scan of `direct-storage/direct-storage-table-planning`
<!-- /DELTA:CHANGED -->
