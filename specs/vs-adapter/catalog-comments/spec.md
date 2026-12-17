# Feature: Catalog Comments

When a virtual schema is created, refreshed, or has its properties set, the adapter passes each table's and column's description from the source catalog to Exasol, so it appears as the virtual table's and virtual column's comment in `SYS.EXA_ALL_TABLES.TABLE_COMMENT`, `SYS.EXA_ALL_COLUMNS.COLUMN_COMMENT`, and every client that displays comments.

## Background

* The Exasol Virtual Schema protocol accepts an optional `comment` string on each `tables[]` and `columns[]` entry of `schemaMetadata` in the `createVirtualSchema`, `refresh`, and `setProperties` responses. Exasol replaces the stored comments of each table a response returns, and a missing `comment` clears one. A partial refresh returns only the requested tables. `COMMENT ON` a virtual table or column is rejected, so the adapter is the only source.
* Exasol rejects the whole response when a comment exceeds 2000 characters. The adapter holds that limit in one constant. Exasol 8 stores no table comment an adapter declares, so on Exasol 8 every virtual table's comment is NULL wherever a scenario expects a table comment, while column comments hold as stated on every version.
* The Iceberg table spec defines a column description: "Fields may have an optional comment or doc string.", serialized as the struct field's `doc`. It defines no table description. The `comment` table property is the convention Spark and Trino write, and Iceberg's Glue catalog copies it to the Glue table description.
* The Delta protocol defines a table description (`metaData.description`, "User-provided description for this table") and no column description. A Unity Catalog Delta table's descriptions come from Unity Catalog's `comment` fields, and a Lakekeeper generic table's description from its catalog `doc`, so no comment is read from a Delta log.
* Direct storage has no standard source of a description and declares no comment.

## Scenarios

### Scenario: An Iceberg table reports its comment property and field docs as comments

* *GIVEN* an Iceberg table, listed through an Iceberg REST catalog or registered in AWS Glue, whose table property `comment` is set, whose top-level fields include one with a `doc`, one without a `doc`, and a struct field with a `doc` whose member also carries a `doc`
* *WHEN* `createVirtualSchema` completes
* *THEN* the virtual table's comment SHALL be the value of the `comment` table property
* *AND* each column's comment SHALL be its top-level field's `doc`, and the column of the field without a `doc` SHALL have no comment
* *AND* the struct column's comment SHALL be its own field's `doc` only, and MUST NOT include a member's `doc`
* *AND* for a Glue-registered Iceberg table the table comment SHALL come from the Iceberg `comment` property, and MUST NOT come from the Glue table description

### Scenario: A Unity Catalog table reports its comment and its columns' comments

* *GIVEN* a Unity Catalog Delta table and a Unity Catalog Parquet table, each registered with a table `comment` and with a `comment` on one column but not on another
* *WHEN* `createVirtualSchema` completes
* *THEN* each virtual table's comment SHALL be the table's Unity Catalog `comment`
* *AND* each column's comment SHALL be that column's Unity Catalog `comment`, and the column without one SHALL have no comment

### Scenario: A Glue Parquet table reports its description and column comments

* *GIVEN* a Glue Hive Parquet table whose `Description` is set, whose data column and partition key each carry a `Comment`, and whose other data column carries none
* *WHEN* `createVirtualSchema` completes
* *THEN* the virtual table's comment SHALL be the Glue table `Description`
* *AND* the data column's and the partition column's comments SHALL be their Glue `Comment`, and the other column SHALL have no comment

### Scenario: An absent description declares no comment

* *GIVEN* a table or column whose source description is absent, and a direct-storage table
* *WHEN* `createVirtualSchema` completes
* *THEN* the adapter SHALL send no `comment` for that table or column, so its Exasol comment is NULL
* *AND* every direct-storage table and column SHALL have no comment

### Scenario: A description over the comment limit is truncated

* *GIVEN* a table whose column description is 2001 characters long, at least one of them a multi-byte UTF-8 character, and whose table description is exactly 2000 characters long
* *WHEN* `createVirtualSchema` completes
* *THEN* `createVirtualSchema` SHALL succeed
* *AND* the column's comment SHALL be the first 2000 characters of its description, counted in Unicode scalar values and never cut inside a character
* *AND* the table's comment SHALL be its full description, unchanged

### Scenario: A NUL character in a description is removed

* *GIVEN* an Iceberg table whose column description is `left`, a NUL character, then `right`
* *WHEN* `createVirtualSchema` completes
* *THEN* the column's comment SHALL be `leftright`, because Exasol silently drops the text after a NUL
* *AND* the adapter SHALL remove every NUL character before it applies the comment limit

### Scenario: REFRESH replaces and clears comments

* *GIVEN* a virtual schema over two Iceberg tables, the first carrying a `comment` property and a field `doc`, the second a `comment` property
* *WHEN* the first table's property and field `doc` change at the source and the virtual schema is refreshed, then change again and a property of the virtual schema is set, then both are removed at the source together with the second table's property and only the first table is refreshed with `REFRESH TABLES`
* *THEN* after the `REFRESH` and after the `SET PROPERTIES` the first table's comment and its column's comment SHALL be the new values
* *AND* after the `REFRESH TABLES` the first table and its column SHALL have no comment
* *AND* the second table, which the partial refresh does not return, SHALL keep its earlier comment

### Scenario: A Lakekeeper generic table reports its doc as its comment

* *GIVEN* a Lakekeeper virtual schema over a Delta generic table whose Lakekeeper `doc` is set and whose Delta log sets `metaData.description` to another text, and a Parquet generic table without a `doc`
* *WHEN* `createVirtualSchema` completes
* *THEN* the Delta generic table's comment SHALL be its `doc`, and MUST NOT be its `metaData.description`
* *AND* the Parquet generic table SHALL have no comment
* *AND* no column of either table SHALL have a comment
