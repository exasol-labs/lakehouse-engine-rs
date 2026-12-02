<!-- DELTA:CHANGED -->
# Feature: Iceberg Type Promotion

Decides at plan time which Iceberg type promotions this engine reads. The engine reads `int` to `long`, `float` to `double`, and decimal precision widening through the format-neutral relaxation cast, reads a top-level `unknown` column and its promotion to any type through the absent-field NULL fill, and refuses a `date` to `timestamp` or `timestamp_ns` promotion by name. A promoted table either returns correct rows or says why it cannot.
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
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
* A top-level `unknown` column declares `VARCHAR(2000000)`. Exasol has no all-NULL type, and `REFRESH` re-declares a promoted column at its new type.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:REMOVED -->
### Scenario: The unknown primitive type is unrepresentable, and the mapping is the tripwire

* *GIVEN* the `iceberg` dependency, whose `PrimitiveType` declares no `Unknown` variant,
  so an Iceberg v3 schema declaring a column of type `unknown` fails to deserialize before any engine
  code runs
* *WHEN* the type-mapping test suite runs
* *THEN* the suite SHALL assert that `iceberg_primitive_to_exasol` and `iceberg_primitive_to_arrow`
  each match every `PrimitiveType` variant EXHAUSTIVELY with no catch-all arm, so a dependency
  upgrade that adds `Unknown`, or `variant`, `geometry`, or `geography`, fails the BUILD rather
  than silently mapping the new variant onto the `VARCHAR(2000000)` / `utf8` fallback
* *AND* this engine MUST NOT add a gate, a refusal message, or a mapping arm for `unknown`, because
  the type cannot reach this engine with the current dependency and such code would be
  unreachable from its first commit
* *AND* the unreachability SHALL be recorded as a tracked exception in the
  repository issue that owns Iceberg `unknown` support and in the upstream `apache/iceberg-rust` issue
  that adds the missing `Unknown` primitive type, rather
  than left as a silent gap, because the spec permits `unknown` → any type at v3+ and this engine
  reads no such table
* *AND* the eventual implementation SHALL be the EXISTING per-file NULL fill rather than a cast,
  because the spec requires an `unknown` column to be omitted from data files and read as all-`null`,
  which is the absent-field case `scan-read-path/scan-execution-field-id-projection-absent-fields` already
  resolves
<!-- /DELTA:REMOVED -->

<!-- DELTA:NEW -->
### Scenario: A top-level unknown column reads as an all-NULL VARCHAR column

* *GIVEN* a format-version 3 Iceberg table with an optional top-level column of type `unknown` and data files written under that schema
* *WHEN* a virtual schema is created over the table and a query reads the column
* *THEN* the virtual schema SHALL declare the column `VARCHAR(2000000)`
* *AND* every row SHALL read NULL for the column, and the table's other columns SHALL read their stored values
* *AND* a filter `IS NULL` on the column SHALL keep every row, and `IS NOT NULL` SHALL keep none
<!-- /DELTA:NEW -->

<!-- DELTA:NEW -->
### Scenario: A promoted unknown column reads NULL from files written before the promotion

* *GIVEN* a format-version 3 Iceberg table whose top-level `unknown` column was promoted to `int` or to `string`, with data files written before and after the promotion
* *WHEN* `REFRESH` runs on the virtual schema and a query reads the column
* *THEN* the virtual schema SHALL declare the column at the promoted type's Exasol type, `DECIMAL(10,0)` for `int` and `VARCHAR(2000000)` for `string`
* *AND* rows from files written before the promotion SHALL read NULL, and rows from files written after it SHALL read their stored values
<!-- /DELTA:NEW -->

<!-- DELTA:NEW -->
### Scenario: A query reading a promoted unknown column before REFRESH fails cleanly when the stored type is not text

* *GIVEN* a virtual schema that declares a column `VARCHAR(2000000)` from its `unknown` type, and a source promotion of that column to `int` after which a data file stores values for it
* *WHEN* a query reads the column before `REFRESH`
* *THEN* the query SHALL fail with the type-mismatch error of `scan-types/type-relaxation`, naming the column, the declared type, and the stored type
* *AND* a query that does not read the column SHALL return its rows
* *AND* a column promoted to `string` SHALL read NULL from files written before the promotion and its stored values from later files, before `REFRESH`
<!-- /DELTA:NEW -->

<!-- DELTA:NEW -->
### Scenario: A nested unknown member is refused by name

* *GIVEN* an Iceberg column whose struct member, list element, or map key or value has type `unknown`
* *WHEN* the pushdown plans a request that reads or emits the column
* *THEN* the request SHALL fail at plan time with a reason naming the column, the member path, and the type `unknown`
<!-- /DELTA:NEW -->
