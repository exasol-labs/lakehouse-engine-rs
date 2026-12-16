# Feature: Catalog Comments

When a virtual schema is created, refreshed, or has its properties set, the adapter passes each table's and column's description from the source catalog to Exasol, so it appears as the virtual table's and virtual column's comment in `SYS.EXA_ALL_TABLES.TABLE_COMMENT`, `SYS.EXA_ALL_COLUMNS.COLUMN_COMMENT`, and every client that displays comments.

<!-- DELTA:CHANGED -->
## Background

* The Exasol Virtual Schema protocol accepts an optional `comment` string on each `tables[]` and `columns[]` entry of `schemaMetadata` in the `createVirtualSchema`, `refresh`, and `setProperties` responses. Exasol replaces the stored comments of each table a response returns, and a missing `comment` clears one. A partial refresh returns only the requested tables. `COMMENT ON` a virtual table or column is rejected, so the adapter is the only source.
* Exasol rejects the whole response when a comment exceeds 2000 characters. The adapter holds that limit in one constant. Exasol 8 stores no table comment an adapter declares, so on Exasol 8 every virtual table's comment is NULL wherever a scenario expects a table comment, while column comments hold as stated on every version.
* The Iceberg table spec defines a column description: "Fields may have an optional comment or doc string.", serialized as the struct field's `doc`. It defines no table description. The `comment` table property is the convention Spark and Trino write, and Iceberg's Glue catalog copies it to the Glue table description.
* The Delta protocol defines a table description (`metaData.description`, "User-provided description for this table") and no column description. A Unity Catalog Delta table's descriptions come from Unity Catalog's `comment` fields, and a Lakekeeper generic table's description from its catalog `doc`, so no comment is read from a Delta log.
* Direct storage has no standard source of a description and declares no comment.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:NEW -->
### Scenario: A Lakekeeper generic table reports its doc as its comment

* *GIVEN* a virtual schema with `GENERIC_TABLES = 'TRUE'` over a Delta generic table whose Lakekeeper `doc` is set and whose Delta log sets `metaData.description` to another text, and a Parquet generic table without a `doc`
* *WHEN* `createVirtualSchema` completes
* *THEN* the Delta generic table's comment SHALL be its `doc`, and MUST NOT be its `metaData.description`
* *AND* the Parquet generic table SHALL have no comment
* *AND* no column of either table SHALL have a comment
<!-- /DELTA:NEW -->
