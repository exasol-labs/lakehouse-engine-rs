# Feature: Iceberg Type Promotion

Decides at plan time which Iceberg type promotions this engine reads. The engine reads `int` to `long`, `float` to `double`, `date` to `timestamp` or `timestamp_ns`, and decimal precision widening through the format-neutral relaxation cast, and reads an `unknown` column and its promotion to any type through the absent-field NULL fill, as Delta `void` is read. A promoted table either returns correct rows or says why it cannot.

## Background

* Iceberg table spec, § Schema Evolution, defines the promotion surface:

> Valid primitive type promotions are:
>
> | Primitive type   | v1, v2 valid type promotions | v3+ valid type promotions    | Requirements |
> |------------------|------------------------------|------------------------------|--------------|
> | `unknown`        |                              | _any type_                   | |
> | `int`            | `long`                       | `long`                       | |
> | `date`           |                              | `timestamp`, `timestamp_ns`  | Promotion to `timestamptz` or `timestamptz_ns` is **not** allowed; values outside the promoted type's range must result in a runtime failure |
> | `float`          | `double`                     | `double`                     | |
> | `decimal(P, S)`  | `decimal(P', S)` if `P' > P` | `decimal(P', S)` if `P' > P` | Widen precision only |

* The decimal rule is precision-only: the scale `S` is unchanged and `P' > P`.
* Bounds-width inference, § Schema Evolution: "Iceberg's Avro manifest format does not store the type of lower and upper bounds, and type promotion does not rewrite existing bounds. For example, when a `float` is promoted to `double`, existing data file bounds are encoded as 4 little-endian bytes rather than 8 little-endian bytes for `double`." The original type must be inferred from the width, and the spec's table includes `timestamp` with 4 bytes as `date` and `timestamp_ns` with 4 bytes as `date`.
* The Iceberg library infers the original type from the bound's width for `long`, `double`, `timestamp`, and `timestamp_ns`, and decodes a decimal bound of any length at the unchanged scale. It decodes a manifest with the schema that manifest carries, so a 4-byte bound sits under a `timestamp` column only in a manifest written after the promotion.
* Partition rule, § Schema Evolution: "Type promotion is not allowed for a field that is referenced by `source-id` or `source-ids` of a partition field if the partition transform would produce a different value after promoting the type." The spec names `date` to `timestamp` or `timestamp_ns` as a promotion where this may happen.
* A promoted member of a nested column renders as `scan-types/nested-json-rendering` states.
* The spec's read rule for `unknown`: § Primitive Types requires it to be "Must be optional with `null` defaults; not stored in data files", and § Parquet states "When reading an `unknown` column, any corresponding column must be ignored and replaced with `null` values". Such a column is absent from every data file, which the per-file NULL fill of `scan-read-path/scan-execution-field-id-projection-absent-fields` already answers.
* An Iceberg table's logical schema comes from its current schema, so a promoted column has its current type. `scan-types/type-relaxation` owns the scan's cast.
* Every failure returns an error, never a panic, and no error text carries a credential value.
* Iceberg `unknown` and Delta `void` mean the same thing, so the scan and pruning treat them the same. A top-level `unknown` column is an ordinary logical field that declares `VARCHAR(2000000)` (`utf8`), because Exasol has no all-NULL type. `REFRESH` re-declares a promoted column at its new type. A nested `unknown` member renders as JSON `null`, as a nested `void` does.
* The engine adds no code for a non-compliant writer that stores an `unknown` field, as iceberg-java reads such a field and Spark and delta-kernel fail on a stored `void` field. Such a field binds like any other column: a Null or text column is read, and any other type fails with the type-mismatch error of `scan-types/type-relaxation`.
* An `unknown` column has no Arrow type, so pruning translates only `IS NULL` and `IS NOT NULL` on it to statistics checks and never a comparison. A compliant file holds no statistics for the column, so it is kept.
* Known limit: a non-compliant writer that records bounds for an `unknown` field makes the Iceberg library fail to read the manifest, so the whole table fails to load, not only the column.

## Scenarios

### Scenario: A promotion this engine reads resolves through the shared relaxation cast

* *GIVEN* an Iceberg table whose schema history records a promotion the spec permits at the table's
  format version and this engine supports, `int` → `long`, `float` → `double`, or `decimal(P,S)` →
  `decimal(P',S)` with `P' > P`, and whose data files straddle that promotion
* *WHEN* the adapter resolves the scan for a pushdown request against that table
* *THEN* the adapter SHALL build the logical schema from the table's current schema, so the
  promoted column's `LogicalField` carries the PROMOTED type rather than any data file's type
* *AND* the adapter SHALL plan the request normally, adding no promotion-specific field to
  `ScanSpec`, `FileEntry`, or `LogicalField`, because the promoted type is already what the logical
  schema names and the cast is the scan's business
  (`scan-types/type-relaxation`)
* *AND* file pruning SHALL keep working across the promotion for these three pairs, because the `iceberg`
  dependency implements the spec's bounds-width inference for `long` from 4 bytes and `double` from 4
  bytes, and decodes a decimal bound length-agnostically at the unchanged scale
* *AND* the resolver MUST NOT re-derive the promotion from the schema history for these pairs, so no
  promotion allow-list exists on the read path, the spec's own writer-side rules already bound which
  pairs a conforming table can present

### Scenario: A date column promoted to timestamp or timestamp_ns reads its rows and prunes its files

* *GIVEN* a format-version 3 Iceberg table whose `date` columns were promoted to `timestamp` and to `timestamp_ns`, with data files written before and after the promotion, and the old files recorded either in a manifest written before the promotion or in one written after it
* *WHEN* a query reads, filters, or aggregates a promoted column
* *THEN* a date from an old file SHALL read as midnight of that day, a NULL SHALL read as NULL, and a value from a later file SHALL read unchanged
* *AND* a filter that compares the column with a `TIMESTAMP` literal SHALL keep exactly the rows whose promoted value matches
* *AND* the adapter SHALL prune old and later files alike on such a filter, so the scan reads only the files whose bounds can match

### Scenario: A date outside the timestamp_ns range fails the query that reads it

* *GIVEN* an Iceberg table whose `date` column was promoted to `timestamp_ns`, and an old data file that holds the date 9999-12-31, which `timestamp_ns` cannot represent
* *WHEN* a query reads the column or filters on it
* *THEN* the query SHALL fail with an error naming the column and the value, and MUST NOT return an altered value or NULL
* *AND* a `date` column of the same file promoted to `timestamp` SHALL read the date
* *AND* when a manifest written after the promotion records that date as a bound, every query that reads the manifest SHALL fail with an error naming the value and the type, because the manifest cannot be decoded

### Scenario: A date column promoted under an identity partition field is refused when its old files are read

* *GIVEN* an Iceberg table partitioned by identity on a `date` column that was promoted to `timestamp`, a promotion the Iceberg spec does not allow
* *WHEN* a query reads a data file written before the promotion
* *THEN* the adapter SHALL refuse the query with an error naming the table and the column
* *AND* a filter on the promoted column MUST NOT drop a matching row of an old file without that error
* *AND* a query whose filter on another column prunes every old file SHALL return its rows

### Scenario: A filter on a date column promoted under a bucket partition field keeps every matching row

* *GIVEN* an Iceberg table partitioned by bucket on a `date` column that was promoted to `timestamp`, whose old files record the bucket of the date and not of the timestamp
* *WHEN* a query filters on the promoted column
* *THEN* the query SHALL return every matching row of the old and the later files
* *AND* the filter SHALL prune no file, while a filter on another column still prunes

### Scenario: A top-level unknown column reads as an all-NULL VARCHAR column

* *GIVEN* a format-version 3 Iceberg table with an optional top-level column of type `unknown` and data files written under that schema
* *WHEN* a virtual schema is created over the table and a query reads the column
* *THEN* the virtual schema SHALL declare the column `VARCHAR(2000000)`
* *AND* every row SHALL read NULL for the column, and the table's other columns SHALL read their stored values
* *AND* a filter `IS NULL` on the column SHALL keep every row, and `IS NOT NULL` SHALL keep none

### Scenario: A promoted unknown column reads NULL from files written before the promotion

* *GIVEN* a format-version 3 Iceberg table whose top-level `unknown` column was promoted to `int` or to `string`, with data files written before and after the promotion
* *WHEN* `REFRESH` runs on the virtual schema and a query reads the column
* *THEN* the virtual schema SHALL declare the column at the promoted type's Exasol type, `DECIMAL(10,0)` for `int` and `VARCHAR(2000000)` for `string`
* *AND* rows from files written before the promotion SHALL read NULL, and rows from files written after it SHALL read their stored values
* *AND* a filter `IS NULL` on the column SHALL keep exactly the rows from files written before the promotion

### Scenario: A query reading a promoted unknown column before REFRESH fails cleanly when the stored type is not text

* *GIVEN* a virtual schema that declares a column `VARCHAR(2000000)` from its `unknown` type, and a source promotion of that column to `int` after which a data file stores values for it
* *WHEN* a query reads a file written after the promotion and reads the column, before `REFRESH`
* *THEN* the query SHALL fail with the type-mismatch error of `scan-types/type-relaxation`, naming the column, the declared type, and the stored type
* *AND* a query that does not read the column SHALL return its rows
* *AND* a column promoted to `string` SHALL read NULL from files written before the promotion and its stored values from later files, before `REFRESH`

### Scenario: A nested unknown member renders as JSON null

* *GIVEN* an Iceberg column whose struct member has type `unknown`, and a data file that stores the column without that member
* *WHEN* a query reads the column
* *THEN* the column SHALL be declared, not refused
* *AND* the member SHALL render as an explicit JSON `null`, and the column's other members SHALL render their stored values
