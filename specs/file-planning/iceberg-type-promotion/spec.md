# Feature: Iceberg Type Promotion

Decides at plan time which Iceberg type promotions this engine reads. The engine reads `int` to `long`, `float` to `double`, and decimal precision widening through the format-neutral relaxation cast, reads a top-level `unknown` column and its promotion to any type through the absent-field NULL fill, and refuses a `date` to `timestamp` or `timestamp_ns` promotion by name. A promoted table either returns correct rows or says why it cannot.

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
* The Iceberg library this engine uses implements that inference for `long` and `double` only. It reads every `timestamp`, `timestamp_ns`, `timestamptz`, and `timestamptz_ns` bound as 8 bytes, so a 4-byte bound under a `timestamp` column fails with `DataInvalid: failed to convert byte slice to array`. It decodes a decimal bound of any length at the unchanged scale.
* That failure is not limited to pruning. The library decodes bounds while it reads a manifest, so an unfiltered `SELECT *`, which reads every manifest, fails too. A second bounds decode in the library can panic, which aborts the UDF's VM and makes the engine SIGKILL every sibling VM of the statement part.
* The refusal is therefore a plan-time gate on the table's schema history, decided before any manifest is read.
* The gate is conservative: it refuses on the recorded promotion alone, without checking whether a pre-promotion data file survives. Establishing that requires the manifest read that fails.
* The spec's read rule for `unknown`: § Primitive Types requires it to be "Must be optional with `null` defaults; not stored in data files", and § Parquet states "When reading an `unknown` column, any corresponding column must be ignored and replaced with `null` values". Such a column is absent from every data file, which the per-file NULL fill of `scan-read-path/scan-execution-field-id-projection-absent-fields` already answers.
* An Iceberg table's logical schema comes from its current schema, so a promoted column has its current type. `scan-types/type-relaxation` owns the scan's cast.
* Every failure returns an error, never a panic, and no error text carries a credential value.
* The plan sets `"constant":null` on each declared column whose type in the table's current schema is `unknown`, so the scan never reads a stored field under its id. The constant ends at promotion. Pruning skips a constant column: its value is known, and a file storing the field with a null count of 0 would otherwise be skipped by `IS NULL`, as iceberg-java binds `IS NULL` on an `unknown` column to always true.
* A top-level `unknown` column declares `VARCHAR(2000000)`. Exasol has no all-NULL type, and `REFRESH` re-declares a promoted column at its new type.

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

### Scenario: A date-to-timestamp promotion is refused at plan time by name

* *GIVEN* an Iceberg table whose schema history records a field id declared `date` in an earlier
  schema and `timestamp` or `timestamp_ns` in the current schema, the spec's v3+ `date` promotion
* *WHEN* the adapter resolves a pushdown request against that table
* *THEN* the adapter SHALL refuse the request with a `UdfError` naming the table, the column, both
  the earlier and the current Iceberg type, and issue #355, the repository issue that tracks this
  gap, so the refusal reads as scoped work rather than a permanent limitation
* *AND* the refusal SHALL be decided from `TableMetadata::schemas_iter` alone, BEFORE any manifest is
  loaded and before `plan_files` runs, because the failure it replaces occurs
  inside manifest deserialization and would otherwise surface as `failed to convert byte slice to
  array`, naming neither the column nor the promotion
* *AND* the refusal SHALL fire for an unfiltered request as well as a filtered one, because the
  bounds decode this gate stands in front of runs during manifest deserialization rather than during
  pruning, so scoping the gate to requests carrying a predicate would leave `SELECT *` broken
* *AND* the gate SHALL refuse the table on the recorded promotion ALONE, without establishing that a
  pre-promotion data file survives, and this conservatism SHALL be stated in the gate's own doc
  comment, proving no old file remains requires the manifest read that fails
* *AND* a table whose `date` column was never promoted SHALL be unaffected, and a table promoted
  `int` → `long`, `float` → `double`, or decimal-precision SHALL keep planning normally, so the gate
  refuses exactly the two `date` rows and nothing adjacent
* *AND* the refusal SHALL be returned as a `UdfError` value, never raised as a panic, and MUST NOT
  contain any vended or static credential value

### Scenario: A top-level unknown column reads as an all-NULL VARCHAR column

* *GIVEN* a format-version 3 Iceberg table with an optional top-level column of type `unknown` and data files written under that schema
* *WHEN* a virtual schema is created over the table and a query reads the column
* *THEN* the virtual schema SHALL declare the column `VARCHAR(2000000)`
* *AND* every row SHALL read NULL for the column, and the table's other columns SHALL read their stored values
* *AND* a filter `IS NULL` on the column SHALL keep every row, and `IS NOT NULL` SHALL keep none

### Scenario: A stored field is ignored while its column's current type is unknown

* *GIVEN* an Iceberg table whose top-level column has type `unknown` in the current schema, and a data file that stores a field with that column's field ID
* *WHEN* a query reads the column
* *THEN* every row SHALL read NULL for the column, because Iceberg "Parquet" requires a reader to ignore a stored field while the current type is `unknown`
* *AND* the decision SHALL follow the table's current schema, not the type the virtual schema declared
* *AND* a filter `IS NULL` on the column SHALL NOT prune the file, even when its statistics record no nulls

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

### Scenario: A nested unknown member is refused by name

* *GIVEN* an Iceberg column whose struct member, list element, or map key or value has type `unknown`
* *WHEN* the pushdown plans a request that reads or emits the column
* *THEN* the request SHALL fail at plan time with a reason naming the column, the member path, and the type `unknown`
