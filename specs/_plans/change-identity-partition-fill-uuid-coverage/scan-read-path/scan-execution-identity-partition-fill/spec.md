# Feature: DataFusion Scan Execution: Identity Partition Fill

Defines what the scan UDF emits for an Iceberg field that the file's own partition spec maps through an `identity` transform. The VS carries each file's manifest partition value in that file's entry, and the scan emits it for that file's rows, ahead of the file's own column and the `initial-default`. A null partition value reads as NULL.

## Background

* The Iceberg table spec (`format/spec.md`, "Column Projection") resolves a field id absent from a data file in this order: (1) "Return the value from partition metadata if an Identity Transform exists for the field and the partition value is present in the `partition` struct on `data_file` object in the manifest", (2) `schema.name-mapping.default`, (3) "Return the default value if it has a defined `initial-default`", (4) "Return `null` in all other cases". The engine implements all four. Rule (2) is a binding rule of `scan-read-path/scan-execution-field-id-projection`, and rule (3) never reads `write-default`, which governs writer-side backfill. A column that only name mapping or its name binds has no field id in the file, so rule (1) precedes that binding.
* The `identity` transform is "Source value, unmodified" for "Any primitive except for `geometry` and `geography`". A data file's `partition` struct (field 102) is the "Partition data tuple, schema based on the partition spec output", and "Manifests in v3 and earlier store files for a single spec", so the files of one table carry different specs after partition evolution. A metadata-only Hive migration (Spark `migrate`, `snapshot`, or `add_files`) registers data files that hold no `identity` source column. Rule (1) covers top-level columns only, a scoped exception: a Hive import produces only top-level partition columns, so an `identity` source nested in a struct keeps rules (2) to (4).
* The scan reuses the partition-value mechanism of `scan-read-path/scan-execution-partition-values`, where a file's value wins over the data file, so a file that carries an identity value reads it even where the file holds the column under the field's id. Rule (1) names only absent field ids, so this is a scoped exception. The spec also requires "Partition values for a data file must be the same for all records stored in the data file", so a conforming file returns the same rows either way. Iceberg Java fills the constant the same way and treats a null constant as present, which this engine follows too. iceberg-rust fills it only for a column absent after name mapping and skips a null value.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: A reconstructed identity value reads the same as a stored one for every admitted type

* *GIVEN* an Iceberg table identity-partitioned on one column of each of these types: `boolean`, `int`, `long`, `float`, `double`, one `decimal` inside and one outside Exasol's DECIMAL domain, `date`, and `string`, and a second table identity-partitioned on a `binary`, a `fixed(16)`, and a `uuid` column
* *AND* the table holds one row in an imported file that holds none of those columns, one row with the same values in a natively written file that holds them, and one imported row whose partition values are all null
* *WHEN* a query selects every column ordered by `id` through the virtual schema
* *THEN* the row from the imported file SHALL equal the row from the native file in every column, so a reconstructed value cannot be told apart from a stored one
* *AND* each column SHALL keep the Exasol type that `scan-types/type-mapping` declares for it, and a `binary`, `fixed(16)`, or `uuid` value SHALL read as the lowercase hex of its bytes
* *AND* the all-null row SHALL be NULL in every partition column
<!-- /DELTA:CHANGED -->
