# Feature: Type Relaxation

Reads a data file whose physical column type is narrower than the table's current logical type, the shape Delta type widening and Iceberg type promotion both leave behind. The scan casts each file's column up to the current type, so a schema-evolved table returns its real values under its current types.

## Background

* Type relaxation is one format-neutral read behavior with two writers. Delta calls it type widening and Iceberg calls it type promotion. Both leave older data files with the pre-change physical type while the current schema carries the changed one. Which pairs a writer can produce is the business of `delta/delta-type-mapping` and `file-planning/iceberg-type-promotion`. This feature reads whatever the logical schema declares.
* Delta protocol, § Reader Requirements for Type Widening: "Readers must allow reading data files written before the table underwent any supported type change, and must convert such values to the current, wider type." § Consistency Between Table Metadata and Data Files: "Any data file column that exists in the table schema MUST have the same type (except as allowed by the [Type Widening] table feature, if enabled)."
* The Iceberg spec has no equivalently direct sentence. Its obligation is derived: § Column Projection says "Columns in Iceberg data files are selected by field id … projection must be done using field ids", and promotion never rewrites a data file, so the cast is the reader's only way to answer. The spec's nearest analogue is its manifest rule, "reading `int` as `long` for promoted fields".
* The cast mechanism already exists. `register_file_list` registers the DataFusion table schema from the scan spec's `LogicalField` list, never from a Parquet footer, for every Iceberg and Delta scan. The Parquet opener then sees a logical file schema with the current type and a physical file schema with the old one. `FieldIdExprAdapterFactory` hands both to DataFusion's `DefaultPhysicalExprAdapterFactory`, whose `rewrite_column` wraps the column in a `CastExpr` on any field inequality. `bind_columns` renames a physical field to the logical name that claims it and never compares data types.
* The cast is inserted per file, because the Parquet opener creates the adapter from each file's own footer schema. A shard whose files straddle the change binds the old files through a cast and the new files through the identity path.
* DataFusion validates castability with `arrow::compute::can_cast_types`, not with either format's promotion rule, and a rejected pair becomes a clean `DataFusionError::Execution` naming the column and both types. `can_cast_types` also accepts narrowing casts that no format permits, so the supported set is decided at plan time by the two format features.
* The two cast sites carry opposite overflow policies. DataFusion's read-side `CastExpr` uses `safe: false` and errors on overflow. The emit boundary's `coerce_batch_to_exa_types` calls `arrow::compute::cast` with the default `safe: true`, which turns an overflowing value into NULL. Every pair in the supported set except row 14 is a widening that holds every source value. A date outside the `timestamp_ns` range fails the query at the read-side cast, so it never reaches the emit boundary.
* The emit boundary needs no pair knowledge. `coerce_batch_to_exa_types` casts every column whose Arrow type differs from the type `target_arrow_type` derives from the `ExaType` the SDK reports for the declared EMITS column. A relaxed column arrives with the current logical type.
* A relaxation can change a column's declared Exasol type: `int` declares `DECIMAL(10,0)` and `long` declares `DECIMAL(20,0)`. `createVirtualSchema` reads the catalog's current schema, so a virtual schema created before the relaxation declares the old type until `REFRESH` (`vs-adapter/refresh-and-set-properties`).
* The supported set is the union of the two formats' rules. Every row is a widening for which `arrow::compute::can_cast_types` reports `true` and no value is lost: a value outside row 14's target range fails the query. This engine tags `byte`, `short`, and `integer` all as `int32` (`delta/delta-type-mapping`), so those widenings show only as an `Int8` or `Int16` physical column under an `Int32` logical one.

  | # | Source → target | Delta | Iceberg | Physical → logical Arrow |
  |---|---|---|---|---|
  | 1 | `int` → `long` | yes | v1+ | `Int32` → `Int64` |
  | 2 | `float` → `double` | yes | v1+ | `Float32` → `Float64` |
  | 3 | `decimal(P,S)` → `decimal(P',S)`, `P' > P` | yes | v1+ | `Decimal128(P,S)` → `Decimal128(P',S)` |
  | 4 | `byte` → `short` | yes | no | `Int8` → `Int32` |
  | 5 | `byte` → `int` | yes | no | `Int8` → `Int32` |
  | 6 | `byte` → `long` | yes | no | `Int8` → `Int64` |
  | 7 | `short` → `int` | yes | no | `Int16` → `Int32` |
  | 8 | `short` → `long` | yes | no | `Int16` → `Int64` |
  | 9 | `byte` / `short` / `int` → `double` | yes | no | `Int8` / `Int16` / `Int32` → `Float64` |
  | 10 | `byte` / `short` / `int` → `decimal(10+k1,k2)` | yes | no | `Int8` / `Int16` / `Int32` → `Decimal128` |
  | 11 | `long` → `decimal(20+k1,k2)` | yes | no | `Int64` → `Decimal128` |
  | 12 | `decimal(p,s)` → `decimal(p+k1,s+k2)`, `k1 ≥ k2 > 0` | yes | no | `Decimal128(p,s)` → `Decimal128(p+k1,s+k2)` |
  | 13 | `date` → `timestamp without time zone` | yes | v3+ | `Date32` → `Timestamp(us, None)` |
  | 14 | `date` → `timestamp_ns` | no | v3+ | `Date32` → `Timestamp(ns, None)` |

* Delta calls row 13 `date` → `timestampNtz`, and Iceberg calls it `date` → `timestamp`. Iceberg's `unknown` → any type needs no cast: a file written before the promotion stores no value for the column, so it reads NULL (`file-planning/iceberg-type-promotion`).
* `long` → `double` is in neither format's rules and is not supported. The Delta protocol lists "`Byte`, `Short` or `Int` -> `Double`" and omits `Long`, which is lossy above 2^53. Iceberg's promotion table has no such row.
* The Iceberg promotions in the supported set (rows 1, 2, 3, 13, and 14) are the `int` → `long`, `float` → `double`, `decimal(P,S)` → `decimal(P',S)`, and `date` → `timestamp` or `timestamp_ns` rows of § Schema Evolution, whose decimal Requirements cell reads "Widen precision only". Row 12's scale growth is Delta-only. Relaxation changes what a present column is cast to, never how an absent one is resolved (`scan-read-path/scan-execution-field-id-projection`).

## Scenarios

### Scenario: A narrow physical column binds to the current wider logical type and is cast per file

* *GIVEN* a scan spec whose logical schema declares a column at the table's CURRENT type, the type after a Delta type widening, an Iceberg type promotion, or a direct-storage footer fold
* *AND* two assigned files, one written BEFORE the change whose physical Parquet column carries the narrow source type, and one written AFTER whose physical column carries the current type
* *WHEN* the scan UDF reads both files in one shard
* *THEN* the UDF SHALL register the DataFusion table schema from the scan spec's `LogicalField` list and MUST NOT infer it from any data file, so the column's declared type is the CURRENT one for both files; the column-binding adapter SHALL choose the narrow physical field by its binding key alone, field-id, declared physical name, or identity, and MUST NOT compare Arrow data types to decide which field binds, because a type-equality binding would fail on exactly the file this scenario exists for
* *AND* the delegated `DefaultPhysicalExprAdapter` SHALL insert the physical-to-logical cast into the physical expression tree, so every filter, projection, aggregate, and join key evaluated by DataFusion sees the column at its CURRENT type rather than its physical one
* *AND* the emitted rows from the OLD file SHALL carry that file's real values widened to the current type, and the emitted rows from the NEW file SHALL carry theirs unchanged; the cast SHALL be decided PER FILE from that file's own footer schema, so a shard straddling the change needs no per-shard grouping by physical layout

### Scenario: The cast resolution holds across every format and stops at the refusal boundary

* *GIVEN* the resolution above applies to an Iceberg scan, a Delta scan, a direct-storage scan, and a Unity Catalog Parquet scan, because all four populate the same `LogicalField` list and install the same adapter
* *WHEN* each format's scan installs that adapter
* *THEN* the resolution SHALL hold identically for all four, and the scan side MUST NOT branch on table format nor on whether a writer or the engine decided the current type
* *AND* a logical type NARROWER than a file's physical column SHALL NOT reach this cast, and SHALL instead be refused as the scenario "A physical type outside the admitted set is refused before any cast" states

### Scenario: A physical type outside the admitted set is refused before any cast

* *GIVEN* a scan spec carrying a logical schema, and assigned files whose physical columns bind to logical columns by field-id, by declared physical name, or by identity
* *WHEN* the scan UDF opens each file
* *THEN* the UDF SHALL hand a bound column to the cast only when its physical type is ADMITTED for the declared logical type, decided per file from that file's own footer schema: admitted when the supported-set owner (`widen`) resolves the pair to the logical type (an equal type or any supported-set row); admitted for two timestamp types when the physical unit equals the logical unit or is coarser, unless the physical type carries a time zone other than `UTC` or `+00:00` and the logical type carries none, because only that pair changes a stored instant; and admitted for a string-tagged logical field against every string encoding and every primitive type the JSON-fallback classifier routes to text (`scan-types/type-mapping`), binary, fixed-size binary, time, an out-of-domain decimal, because that text rendering IS the declared type, a deliberate Exasol trade-off since Exasol has no binary or time type; and admitted for a variable-length `binary` logical field against every binary encoding, because the cast keeps every byte; and admitted for a physical `Null` column under every logical type, because an all-NULL column's cast changes no value
* *AND* a dictionary-encoded physical column that no rule above admits SHALL be judged by its value type

### Scenario: A refused pair fails only a query that reads it, for every format, with no credential in the error

* *GIVEN* a bound column pair that no admission rule above admits, reached through any binding key, field-id, declared physical name, or identity, on any scan source
* *WHEN* a query references that column in its projection or filter
* *THEN* the UDF SHALL fail the query with a clean error naming the table's storage location, the column, the declared type, and the physical type, for every refused pair, including `double` under `int`, `int64` under `int32`, `timestamp` under `date`, `string` under a numeric type, and a numeric type under `string`, and the error MUST NOT contain any credential value; the UDF MUST NOT cast a refused pair, so no truncated, rounded, overflowing, or unparseable value reaches a filter, an aggregate, or an emitted row
* *AND* a query that references no refused column of a file SHALL still read that file, and a nested-descriptor column's JSON rendering, an unclaimed column's NULL-fill, `initial-default`, and required-absent error, and a spec without a logical schema SHALL keep their recorded behavior, because none of them reaches the cast
* *AND* the rule SHALL hold identically for every format and every binding key

### Scenario: Every supported relaxation pair casts without losing a value

* *GIVEN* a Parquet column whose physical Arrow type and logical Arrow type form one of the 14 rows of the supported-set table above: `Int8`/`Int16`/`Int32` → `Int32`/`Int64`, `Int8`/`Int16`/`Int32` → `Float64`, `Float32` → `Float64`, `Int8`/`Int16`/`Int32`/`Int64` → `Decimal128`, `Decimal128(P,S)` → `Decimal128(P',S)` and `Decimal128(p+k1,s+k2)`, or `Date32` → `Timestamp(us, None)` or `Timestamp(ns, None)`
* *WHEN* the scan reads that column from a file written at the physical type under a logical schema that carries the target type
* *THEN* the scan SHALL cast the column to the target type and return every value the target type holds unchanged
* *AND* `long` → `double` SHALL NOT be a supported relaxation, because neither format permits it, although `arrow::compute::can_cast_types` admits it
* *AND* the proof SHALL assert `arrow::compute::can_cast_types` for every supported-set pair and fail when an `arrow-cast` upgrade withdraws one
* *AND* the proof's list of supported pairs SHALL be a hand-written pin asserted against the production widening owner, never generated from it, so a supported-set row with no matching rule in that owner fails

### Scenario: A relaxed column crosses the emit boundary at its declared Exasol type

* *GIVEN* a scan whose relaxed column has been cast to the table's current logical Arrow type, and an
  `EMITS` declaration derived from that same current type
* *WHEN* the scan coerces the batch at the emit boundary before emitting it
* *THEN* `coerce_batch_to_exa_types` SHALL treat the column exactly as it treats an unevolved column
  of that type, and this feature MUST NOT add any relaxation-aware branch, pair table, or allow-list
  to the emit path, because the column already carries its current type by the time it arrives
* *AND* the emitted value SHALL equal the source file's value widened to the current type, with no
  value replaced by NULL, because every supported pair is a widening and no widening can overflow the
  emit cast's `safe: true` policy
* *AND* the `EMITS` type SHALL be derived from the catalog's CURRENT schema for the request being
  planned, so a relaxation that moves a column's declared Exasol type, `int`'s `DECIMAL(10,0)`
  becoming `long`'s `DECIMAL(20,0)`, moves the emitted type with it
* *AND* a virtual schema created before the relaxation SHALL keep declaring the OLD Exasol type until
  it is refreshed, and that staleness SHALL be resolved by `REFRESH VIRTUAL SCHEMA`
  (`vs-adapter/refresh-and-set-properties`) rather than by any scan-side compensation, because the
  scan is not the owner of a declaration Exasol already stored

### Scenario: The supported pair set answers a plan-time widening question from one production owner

* *GIVEN* the 14-row supported-set table above, and a plan-time caller holding two concrete Arrow types for one column read from two Parquet footers
* *WHEN* that caller asks which of the two types the column resolves to
* *THEN* exactly ONE production item SHALL answer, taking the two Arrow types and returning the WIDER one when either ordering is a row of the supported set, and returning NO answer otherwise
* *AND* the item SHALL answer over the CONCRETE types rather than over row names, so a decimal row's precision and scale conditions are evaluated on the actual pair, `decimal(10,2)` with `decimal(12,2)` resolves to `decimal(12,2)` by row 3, and `decimal(10,2)` with `decimal(20,5)` resolves to `decimal(20,5)` by row 12
* *AND* it SHALL return NO answer for two types whose widening is supported in NEITHER direction, so a caller reports a conflict rather than guessing, and `decimal(12,2)` with `decimal(10,5)` SHALL be such a pair because neither ordering satisfies a row
* *AND* it SHALL return the shared type unchanged for two EQUAL types, so an unevolved column costs no special case at the caller
* *AND* it MUST NOT consult `arrow::compute::can_cast_types`, because that function also accepts narrowing casts no format permits, which is the recorded reason the supported set is decided at plan time
* *AND* it MUST NOT add, remove, or parameterize a row of the supported-set table, so `long` → `double` stays absent and this scenario changes no scan-time answer

### Scenario: A catalog string column over binary file data reads as text

* *GIVEN* a Glue Parquet table whose catalog declares `name string`, and a data file that stores `name` as a Parquet `BYTE_ARRAY` without the string annotation
* *WHEN* a query reads `name`
* *THEN* the scan SHALL render it as text, because the catalog declares it a string
* *AND* a value that is not valid UTF-8 SHALL fail the query and MUST NOT be returned altered
