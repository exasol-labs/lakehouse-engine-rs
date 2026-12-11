# Feature: Column Nullability

`createVirtualSchema`, `refresh`, and `setProperties` report a virtual column NOT NULL to Exasol exactly when its column note declares it non-nullable, carries no `refused` member, and its Exasol type is neither character nor `DOUBLE`. Every other column stays nullable.

## Background

* Exasol reads a column's nullability from the optional `isNullable` member of its `columns[]` entry and shows it as `COLUMN_IS_NULLABLE` in `SYS.EXA_ALL_COLUMNS`. A column without the member is nullable.
* The column note of `vs-adapter/column-source-notes` decides it: `sourceType.nullable` false and no `refused` member. An unreadable note reports nullable. The note keeps the source nullability whatever Exasol is told.
* Exasol rewrites no pushdown from a NOT NULL declaration, so every query still reaches the adapter's declaration checks.

## Scenarios

### Scenario: A non-nullable declared column is reported NOT NULL to Exasol

* *GIVEN* virtual schemas over an Iceberg table with a required column `id` and an optional column `score`, a Unity Catalog Delta table whose catalog marks `id` non-nullable, and tables of every other catalog kind
* *WHEN* `createVirtualSchema`, `refresh`, or `setProperties` completes
* *THEN* on Exasol 2025.x and later `SYS.EXA_ALL_COLUMNS` SHALL report a column as not nullable exactly when its note declares it non-nullable, carries no `refused` member, and its Exasol type is neither character nor `DOUBLE`, and SHALL report every other column as nullable
* *AND* on Exasol 8.x `SYS.EXA_ALL_COLUMNS` SHALL report `COLUMN_IS_NULLABLE` NULL for every virtual column, because that engine does not record an adapter's nullability
* *AND* a required Iceberg column and a Delta column with `nullable` false SHALL be the only non-nullable declarations, and Unity Parquet, Glue Hive Parquet, and direct-storage columns SHALL be declared nullable, because a file that lacks the column reads NULL for it
* *AND* a column whose Exasol type is character or `DOUBLE` SHALL be reported nullable whatever its source declares, because Exasol reads an empty string as NULL and the scan emits `NaN` as NULL
* *AND* a refused column SHALL be reported nullable whatever its source declares, because a refused column reads no value

### Scenario: A query over a NOT NULL virtual column returns the rows native Exasol returns

* *GIVEN* a virtual table whose required Iceberg column `id` is reported NOT NULL, with no source change since the last `REFRESH`, and a native Exasol table holding the same rows with `id` declared NOT NULL
* *WHEN* queries filter on `id IS NULL` and on `id IS NOT NULL`, a query computes `COUNT(id)`, and a left outer join with unmatched rows on the virtual table's side computes `COUNT(id)` or filters on `id IS NULL`
* *THEN* each query SHALL return the rows the same query returns over the native table
* *AND* the pushdown of `id IS NOT NULL` SHALL carry the predicate, because Exasol rewrites no pushdown from the NOT NULL declaration and every query still reaches the adapter's declaration checks
