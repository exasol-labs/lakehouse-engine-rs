# Feature: Column Source Notes

When a virtual schema is created, refreshed, or has its properties set, the adapter records each virtual column's declared source shape in that column's own `adapterNotes`, for every catalog kind. Every pushdown takes the table's logical schema, partition columns, and refused columns from those notes, and no format reader derives a schema at pushdown.

<!-- DELTA:CHANGED -->
## Background

* The Exasol Virtual Schema protocol accepts an `adapterNotes` string on each `columns[]` entry of `schemaMetadata.tables[]`. Exasol persists it in `SYS.EXA_ALL_VIRTUAL_COLUMNS.ADAPTER_NOTES` and returns it on every pushdown in `involvedTables[].columns[].adapterNotes`, for a single-table request and for each join leg.
* A column note is one JSON object string with up to three members, the same for every catalog kind. `sourceType` is the column's logical field in the scan spec's own JSON encoding (`field_id`, `name`, `arrow_type`, `nullable`, `initial_default`, `nested`, `physical_name`), with `name` in the source's own spelling because the scan binds an identity-bound column by it; the Exasol column name is its uppercase fold. `partition` is the column's 0-based position among the table's ordered partition columns, present only on a partition column. `refused` is the reason a pushdown refuses the column, present only on a refused column.
* A column's note, its Exasol `dataType`, and its NOT NULL declaration are written in the same response, so they go stale together when the source evolves without a `REFRESH`. The note also fixes the binding key, the nullability, the nested members, and the partition position. A stale non-nullable declaration fails the query rather than drop NULL rows. `REFRESH` rewrites all three together.
* A pushdown still loads per query what is not the schema: Iceberg table metadata and manifests, the Delta snapshot, the Unity or Glue table response, and the direct-storage file listing.
* Exasol persists a column note of at most 2,000,000 characters (sqlCode `04000`, "Maximum adapterNotes length exceeded (2000000)"). The limit counts characters, not bytes, and applies to `createVirtualSchema`, `refresh`, and `setProperties`. One adapter constant holds it. A wide nested column produces the longest notes, because `sourceType.nested` names every member recursively.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:NEW -->
### Scenario: A non-nullable declared column is reported NOT NULL to Exasol

* *GIVEN* virtual schemas over an Iceberg table with a required column `id` and an optional column `score`, a Unity Catalog Delta table whose catalog marks `id` non-nullable, and tables of every other catalog kind
* *WHEN* `createVirtualSchema`, `refresh`, or `setProperties` completes
* *THEN* `SYS.EXA_ALL_COLUMNS` SHALL report a column as not nullable exactly when its note declares it non-nullable and carries no `refused` member, and SHALL report every other column as nullable
* *AND* a required Iceberg column and a Delta column with `nullable` false SHALL be the only non-nullable declarations, and Unity Parquet, Glue Hive Parquet, and direct-storage columns SHALL be declared nullable, because a file that lacks the column reads NULL for it
* *AND* a refused column SHALL be reported nullable whatever its source declares, because a refused column reads no value
<!-- /DELTA:NEW -->

<!-- DELTA:NEW -->
### Scenario: A query over a NOT NULL virtual column returns the rows native Exasol returns

* *GIVEN* a virtual table whose required Iceberg column `id` is reported NOT NULL, with no source change since the last `REFRESH`, and a native Exasol table holding the same rows with `id` declared NOT NULL
* *WHEN* queries filter on `id IS NULL` and on `id IS NOT NULL`, a query computes `COUNT(id)`, and a left outer join with unmatched rows on the virtual table's side computes `COUNT(id)` or filters on `id IS NULL`
* *THEN* each query SHALL return the rows the same query returns over the native table
* *AND* the pushdown of `id IS NOT NULL` SHALL carry the predicate, because Exasol rewrites no pushdown from the NOT NULL declaration and every query still reaches the adapter's declaration checks
<!-- /DELTA:NEW -->
