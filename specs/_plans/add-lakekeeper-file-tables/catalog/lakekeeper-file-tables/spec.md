# Feature: Lakekeeper File Tables

A virtual schema with `CATALOG_KIND = 'LAKEKEEPER'` exposes each generic table of a non-tabular format, such as `pdf` or `png`, as a file table: one row per chunk of each file under the table's base location, with the chunk's bytes as base64 text. A UDF in any Exasol script language groups a file's rows, decodes them, and processes the file, for example with OCR.

## Background

* A file table is a Lakekeeper generic table whose `format` is neither `iceberg`, `delta`, nor `parquet`, compared without regard to case (`catalog/lakekeeper-generic-tables`). Lakekeeper catalogs only its `base-location`, so the adapter lists the objects under that location with the table's vended credential.
* Exasol has no binary large object type, and a `VARCHAR` holds at most 2,000,000 characters, so a file reaches Exasol as rows of chunks, each at most `FILE_CHUNK_SIZE` bytes (default 1048576) before encoding.
* A chunk is base64 text in the RFC 4648 § 4 standard alphabet, with `=` padding and no line breaks.
* A file table's columns are fixed and come from no file: `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, `CONTENT_TYPE`, `CHUNK_INDEX`, `CHUNK_COUNT`, and `CHUNK`.

## Scenarios

### Scenario: A generic table of another format is listed as a file table

* *GIVEN* a `LAKEKEEPER` virtual schema and vending, over a namespace that holds an Iceberg table, a generic table of format `pdf` whose `base-location` holds objects, and a generic table of format `Files` whose `base-location` holds no object
* *WHEN* `createVirtualSchema` completes
* *THEN* the response SHALL list both generic tables as file tables, each named by the rule that names an Iceberg table (`vs-adapter/create-virtual-schema`)
* *AND* each file table SHALL declare, in this order, `FILE_PATH VARCHAR(2000000) UTF8`, `FILE_SIZE DECIMAL(18,0)`, `LAST_MODIFIED` as the `TIMESTAMP` that `scan-types/type-mapping-timestamp-precision` declares for a microsecond timestamp, `CONTENT_TYPE VARCHAR(2000000) UTF8`, `CHUNK_INDEX DECIMAL(18,0)`, `CHUNK_COUNT DECIMAL(18,0)`, and `CHUNK VARCHAR(2000000) UTF8`, with only `CHUNK` nullable
* *AND* the table without objects SHALL be listed and SHALL return no row
* *AND* each file table's identifier note SHALL be `{"name": <dotted catalog identifier>, "format": "files"}`, and its comment SHALL be the table's `doc`
* *AND* the adapter MUST NOT read any object's bytes or the generic table's `schema` field to declare a file table

### Scenario: A file table returns each file as base64 chunks

* *GIVEN* a file table with `FILE_CHUNK_SIZE` absent, whose `base-location` holds `a.pdf` of 2500000 bytes, `scans/b.PNG` of 10 bytes, `notes/c` with no extension, `_tmp/d.pdf`, and `.keep`, and the zero-length directory marker `scans/`
* *WHEN* a query selects every column
* *THEN* `a.pdf` SHALL read as three rows with `CHUNK_INDEX` 0, 1, and 2 and `CHUNK_COUNT` 3, whose chunks hold 1048576, 1048576, and 402848 bytes, and the decoded chunks joined in `CHUNK_INDEX` order SHALL equal the object's bytes
* *AND* each row SHALL carry the object key relative to `base-location` in `FILE_PATH`, the object's byte size in `FILE_SIZE`, and its last-modified instant from the listing, in UTC, in `LAST_MODIFIED`
* *AND* `CONTENT_TYPE` SHALL be the media type of the file extension, compared without regard to case, such as `application/pdf` for `a.pdf` and `image/png` for `scans/b.PNG`, and `application/octet-stream` for `notes/c` and for an unknown extension
* *AND* `_tmp/d.pdf`, `.keep`, and `scans/` SHALL be absent, by the any-file-at-any-depth pattern of `direct-storage/parquet-directory-seam-file-listing`
* *AND* after `ALTER VIRTUAL SCHEMA ... SET FILE_CHUNK_SIZE = '1500000'`, the next query SHALL read `a.pdf` as two rows
* *AND* the scan SHALL fetch each chunk with its own ranged read, and a row scan MUST NOT hold a whole file in memory

### Scenario: An empty file reads as one row with a NULL chunk

* *GIVEN* a file table whose `base-location` holds the zero-length object `empty.txt`
* *WHEN* a query selects every column
* *THEN* `empty.txt` SHALL read as one row with `FILE_SIZE` 0, `CHUNK_INDEX` 0, `CHUNK_COUNT` 0, and a NULL `CHUNK`, unlike the Parquet seam, which skips a zero-length object

### Scenario: A filter on a file attribute drops files before any file is read

* *GIVEN* a file table and a native Exasol copy of its rows
* *WHEN* a query filters on `FILE_PATH` with `LIKE '%.pdf'`, on `FILE_SIZE` with `<`, on `LAST_MODIFIED` with `>=`, on `CONTENT_TYPE` with `=`, and on their combinations under `AND`, `OR`, and `NOT`
* *THEN* the query SHALL return the rows the same query returns on the native copy
* *AND* the adapter SHALL drop each file the filter rejects before it shards the file list, evaluating the filter as `file-pruning/partition-predicate-declared-types` evaluates a Hive partition predicate, so the scan reads no byte of a dropped file
* *AND* a conjunct over `CHUNK_INDEX`, `CHUNK_COUNT`, or `CHUNK` SHALL drop no file at plan time and SHALL apply in the scan

### Scenario: A file table answers every pushdown shape as a native copy does

* *GIVEN* a file table, an Iceberg table of the same namespace whose rows name file paths, and a native Exasol copy of the file table's rows
* *WHEN* queries read the file table as a row scan, a top-N on `FILE_SIZE`, a grouped aggregate of `COUNT(*)` and `SUM(FILE_SIZE)` by `CONTENT_TYPE`, a `COUNT(DISTINCT FILE_PATH)`, and an inner join with the Iceberg table on the file path, and as the input of a SET UDF grouped by `FILE_PATH` that decodes each file and emits its byte length
* *THEN* each query SHALL return the rows the same query returns on the native copy
* *AND* the SET UDF SHALL emit each file's `FILE_SIZE`
* *AND* the file table MUST NOT be a join's broadcast dimension, so a join takes the file table's own fan-out or the unaccelerated wrapper, and no node holds every file's chunks

### Scenario: A file changed after planning fails the query

* *GIVEN* a query over a file table whose object `a.pdf` is overwritten or deleted after the adapter listed it and before the scan reads its chunks
* *WHEN* the scan reads `a.pdf`
* *THEN* the query SHALL fail with an error that names the table and `a.pdf` and states that the file changed after the query was planned
* *AND* the scan MUST NOT emit chunks of two versions of one file
* *AND* the error MUST NOT contain a vended or static credential value
