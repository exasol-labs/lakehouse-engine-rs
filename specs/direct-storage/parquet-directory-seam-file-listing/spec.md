# Feature: Parquet Directory Seam: File Listing

The Parquet directory seam lists the data files under a storage prefix recursively in a deterministic order. It applies one of three file patterns, excludes hidden segments, excludes zero-length objects under the two Parquet patterns, applies a file-keep predicate to each file's partition values before any footer is read, and lists a catalog-registered location by its raw object key.

## Background

* The seam names no catalog kind, no table format, and no Exasol virtual-schema property. The listing answer takes an object store, a prefix, the caller's declared partition columns, and a file-keep predicate over partition values. It returns the files and their partition values, reads no footer, and shares its file rules with the schema-resolving answer.
* The schema-resolving answer serves direct-storage table enumeration (`direct-storage/parquet-directory-seam`). The listing answer serves every pushdown over Parquet files: direct-storage planning, whose partition columns come from the column notes (`vs-adapter/column-source-notes`), and the catalog-declared Parquet readers (`unity-catalog/unity-parquet-table-planning`, `glue/glue-table-planning`).
* The plain listing step applies the file pattern and the fixed hidden-segment rule. The folder-name partition inference is layered on it. The Glue reader uses the plain step alone, because Glue supplies each partition's values.
* `direct-storage/direct-storage-hive-partitioning` specifies Hive-style partition discovery, including the key-name rule both answers apply: a key matches its column under the uppercase fold, and two spellings of one key fail.

## Scenarios

### Scenario: Data files are listed recursively in a deterministic order

* *GIVEN* a storage prefix holding `p1.parquet`, `a/p2.parquet`, `a/b/p3.parquet`, `_SUCCESS`, `_metadata`, `p1.parquet.crc`, `_staging/p4.parquet`, and `.hidden/p5.parquet`
* *WHEN* the seam lists that prefix's data files under the Parquet-at-any-depth file pattern
* *THEN* it SHALL return `p1.parquet`, `a/p2.parquet`, and `a/b/p3.parquet`, recursing to unlimited depth, so a plain subdirectory contributes files rather than being skipped or becoming its own unit
* *AND* it SHALL return ONLY objects whose name ends in `.parquet`, so `_SUCCESS`, `_metadata`, and `p1.parquet.crc` are excluded by that rule alone
* *AND* it SHALL exclude every object any of whose path segments below the prefix begins with `_` or `.`, so `_staging/p4.parquet` and `.hidden/p5.parquet` are excluded even though their file names qualify
* *AND* it SHALL carry each returned file's byte size from the listing response, so no consumer issues an object-store HEAD for a size the listing already reported
* *AND* it SHALL return the files in a DETERMINISTIC order that does not depend on the store's listing order, because the sample-one-file mode reads the same footer on the enumeration path and the plan path only when both see one order

### Scenario: A file-keep predicate narrows the files before any footer is read

* *GIVEN* a prefix whose files sit under `year=2025/` and `year=2026/` directories, a caller that declares the partition column `year`, and a file-keep predicate that rejects every file whose `year` value is not `2026`
* *WHEN* the caller asks the listing answer for that prefix's files
* *THEN* the seam SHALL evaluate the predicate on each file's filled partition values and SHALL return only the kept files
* *AND* the seam SHALL read no footer, kept or rejected
* *AND* the schema-resolving answer SHALL take no file-keep predicate, so enumeration always declares a table from its complete listing

### Scenario: The listing answer serves a caller that declares its own partition columns

* *GIVEN* a storage prefix holding `YEAR=2024/region=eu/a.parquet`, `YEAR=2025/b.parquet`, `other=x/c.parquet`, and `_SUCCESS`, and a caller that declares the partition columns `year` and `region`
* *WHEN* the caller asks the seam for that prefix's files against those declared columns
* *THEN* the seam SHALL return the files the recursive-listing rules of this feature select, in the same deterministic order, each with its byte size and its partition values
* *AND* each file's partition-value map SHALL carry EVERY declared column, keyed by the caller's spelling and filled from the path segment whose key equals that column under the uppercase fold, the deepest such segment winning, so `YEAR=2025` fills `year` and a column with no segment reads no value
* *AND* a segment naming no declared column SHALL contribute nothing, so `other=x` is a plain directory

### Scenario: The listing answer reads no footer and shares its file rules with the schema-resolving answer

* *GIVEN* the same declaring caller and storage prefix
* *WHEN* the caller asks the seam for that prefix's files against its declared columns
* *THEN* the seam SHALL read NO footer, fold NO schema, and declare NO partition column from the paths, because the caller owns the schema, and the file-keep predicate SHALL run on the filled values before the files are returned, exactly as it does for the schema-resolving answer
* *AND* the listing answer SHALL share the listing, the data-file rule, the segment parser, and the value decoding with the schema-resolving answer, so the two answers cannot disagree about which objects are data files or how a segment value decodes

### Scenario: The file pattern selects the listing depth and the file-name rule

* *GIVEN* a storage prefix holding `a.parquet`, `b` (no extension), `sub/c.parquet`, `sub/d`, `_SUCCESS`, `.hidden`, a zero-length object `e.parquet`, and a zero-length object `dir/` whose key ends in `/`
* *WHEN* the seam lists that prefix under each of its three file patterns, Parquet-at-any-depth, any-direct-child, and any-file-at-any-depth
* *THEN* Parquet-at-any-depth SHALL return `a.parquet` and `sub/c.parquet`, objects at any depth whose name ends in `.parquet`
* *AND* any-direct-child SHALL return `a.parquet` and `b`, the prefix's direct children of any name, listed through a delimiter listing, so no object below a subdirectory is fetched
* *AND* any-file-at-any-depth SHALL return `a.parquet`, `b`, `e.parquet`, `sub/c.parquet`, and `sub/d`, objects at any depth of any name, zero-length ones included, and never an object whose key ends in `/`
* *AND* under every pattern, an object with a segment below the prefix that begins with `_` or `.` SHALL NOT be a data file, and under the two Parquet patterns neither SHALL a zero-length object
* *AND* every listed file SHALL carry its size and last-modified instant from the listing response, so no consumer issues a per-file request for either
* *AND* the pattern SHALL be an internal parameter: direct storage and Unity Parquet pass Parquet-at-any-depth, Glue passes any-direct-child, the Lakekeeper file table passes any-file-at-any-depth, and no virtual-schema property sets it

### Scenario: A catalog-registered location is listed by its raw object key

* *GIVEN* the Glue location `s3://bucket/tbl/p_str=a b%2Fc/` and an object stored at the literal key `tbl/p_str=a b%2Fc/f1`
* *WHEN* the seam derives the store prefix of that location as a raw key and lists it
* *THEN* the prefix SHALL be `tbl/p_str=a b%2Fc`, taken verbatim without percent-decoding, so the listing returns `f1`
* *AND* the path the seam returns for `f1` SHALL resolve back to the same object key through the scan's path reconstruction
* *AND* the seam SHALL decode a direct-storage or Unity Parquet storage URI as a URL

### Scenario: Two spellings of one declared partition key fail the listing answer

* *GIVEN* a storage prefix holding `year=2024/a.parquet` and `Year=2025/b.parquet`, and a caller that declares the partition column `year`
* *WHEN* the caller asks the seam for that prefix's files against that declared column
* *THEN* the seam SHALL fail with an error naming both spellings and the path of a file carrying each, per `direct-storage/direct-storage-hive-partitioning`
* *AND* the seam SHALL detect the two spellings before it applies the file-keep predicate, so a predicate that would reject one of the files does not hide the conflict
* *AND* two spellings of a key that names no declared column SHALL NOT fail, because such a segment contributes nothing
