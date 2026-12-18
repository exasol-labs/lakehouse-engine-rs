<!-- DELTA:CHANGED -->
# Feature: Parquet Directory Seam: File Listing

The Parquet directory seam lists the data files under a storage prefix recursively in a deterministic order. It applies one of three file patterns, excludes hidden segments, excludes zero-length objects under the two Parquet patterns, applies a file-keep predicate to each file's partition values before any footer is read, and lists a catalog-registered location by its raw object key.
<!-- /DELTA:CHANGED -->

## Background

* The seam names no catalog kind, no table format, and no Exasol virtual-schema property. The listing answer takes an object store, a prefix, the caller's declared partition columns, and a file-keep predicate over partition values. It returns the files and their partition values, reads no footer, and shares its file rules with the schema-resolving answer.
* The schema-resolving answer serves direct-storage table enumeration (`direct-storage/parquet-directory-seam`). The listing answer serves every pushdown over Parquet files: direct-storage planning, whose partition columns come from the column notes (`vs-adapter/column-source-notes`), and the catalog-declared Parquet readers (`unity-catalog/unity-parquet-table-planning`, `glue/glue-table-planning`).
* The plain listing step applies the file pattern and the fixed hidden-segment rule. The folder-name partition inference is layered on it. The Glue reader uses the plain step alone, because Glue supplies each partition's values.
* `direct-storage/direct-storage-hive-partitioning` specifies Hive-style partition discovery, including the key-name rule both answers apply: a key matches its column under the uppercase fold, and two spellings of one key fail.


## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: The file pattern selects the listing depth and the file-name rule

* *GIVEN* a storage prefix holding `a.parquet`, `b` (no extension), `sub/c.parquet`, `sub/d`, `_SUCCESS`, `.hidden`, a zero-length object `e.parquet`, and a zero-length object `dir/` whose key ends in `/`
* *WHEN* the seam lists that prefix under each of its three file patterns, Parquet-at-any-depth, any-direct-child, and any-file-at-any-depth
* *THEN* Parquet-at-any-depth SHALL return `a.parquet` and `sub/c.parquet`, objects at any depth whose name ends in `.parquet`
* *AND* any-direct-child SHALL return `a.parquet` and `b`, the prefix's direct children of any name, listed through a delimiter listing, so no object below a subdirectory is fetched
* *AND* any-file-at-any-depth SHALL return `a.parquet`, `b`, `e.parquet`, `sub/c.parquet`, and `sub/d`, objects at any depth of any name, zero-length ones included, and never an object whose key ends in `/`
* *AND* under every pattern, an object with a segment below the prefix that begins with `_` or `.` SHALL NOT be a data file, and under the two Parquet patterns neither SHALL a zero-length object
* *AND* every listed file SHALL carry its size and last-modified instant from the listing response, so no consumer issues a per-file request for either
* *AND* the pattern SHALL be an internal parameter: direct storage and Unity Parquet pass Parquet-at-any-depth, Glue passes any-direct-child, the Lakekeeper file table passes any-file-at-any-depth, and no virtual-schema property sets it
<!-- /DELTA:CHANGED -->
