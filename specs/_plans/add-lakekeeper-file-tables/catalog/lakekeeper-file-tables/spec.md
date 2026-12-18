# Feature: Lakekeeper File Tables

A virtual schema with `CATALOG_KIND = 'LAKEKEEPER'` exposes each generic table of a non-tabular format, such as `pdf` or `png`, as a file table: one row per file under the table's base location, with a presigned `FILE_URL` that reads the file. A scalar UDF in any Exasol script language opens the URL and processes the file, for example with OCR.

## Background

* A file table is a Lakekeeper generic table whose `format` is neither `iceberg`, `delta`, nor `parquet`, compared without regard to case (`catalog/lakekeeper-generic-tables`). Lakekeeper catalogs only its `base-location`, so the adapter lists the objects under that location with the table's vended credential.
* A file table's columns are fixed and come from no file: `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, `CONTENT_TYPE`, and `FILE_URL`.
* `FILE_URL` is a bearer credential: whoever holds it can read the file until it expires, outside Exasol too. The scan signs it at query time, so it never appears in pushdown SQL.
* On S3-compatible storage, `FILE_URL` is a SigV4 presigned `GET` URL for the one object, signed with the vended session credential. It expires after `FILE_URL_EXPIRY` seconds (default 3600) or when the vended session credential expires, whichever comes first.
* On ADLS Gen2, Lakekeeper vends a SAS scoped to the table's directory, and no per-file SAS can be derived from a SAS. `FILE_URL` is the object's HTTPS URL followed by the vended SAS, so it carries the permissions Lakekeeper vends to the CONNECTION's principal for the table's directory: read and list for a principal with read grants only, and write or delete as well for a principal Lakekeeper grants them, and expires when Lakekeeper's SAS expires; `FILE_URL_EXPIRY` has no effect. This is a scoped exception to vended credentials travelling only inside the sealed envelope (`storage-access/scan-spec-credential-reference`). It grants no more than a `SELECT` on the table only when the principal holds read grants alone, so a file table on ADLS needs a read-only principal.

## Scenarios

### Scenario: A generic table of another format is listed as a file table

* *GIVEN* a `LAKEKEEPER` virtual schema and vending, over a namespace that holds an Iceberg table, a generic table of format `pdf` whose `base-location` holds objects, and a generic table of format `Files` whose `base-location` holds no object
* *WHEN* `createVirtualSchema` completes
* *THEN* the response SHALL list both generic tables as file tables, each named by the rule that names an Iceberg table (`vs-adapter/create-virtual-schema`)
* *AND* each file table SHALL declare, in this order, `FILE_PATH VARCHAR(2000000) UTF8`, `FILE_SIZE DECIMAL(18,0)`, `LAST_MODIFIED` as the `TIMESTAMP` that `scan-types/type-mapping-timestamp-precision` declares for a microsecond timestamp, `CONTENT_TYPE VARCHAR(2000000) UTF8`, and `FILE_URL VARCHAR(2000000) UTF8`, none nullable
* *AND* the table without objects SHALL be listed and SHALL return no row
* *AND* each file table's identifier note SHALL be `{"name": <dotted catalog identifier>, "format": "files"}`, and its comment SHALL be the table's `doc`
* *AND* the adapter MUST NOT read any object's bytes or the generic table's `schema` field to declare a file table

### Scenario: A file table returns one row per file with a URL that reads it

* *GIVEN* a file table on S3-compatible storage whose `base-location` holds `a.pdf` of 2500000 bytes, `scans/b.PNG` of 10 bytes, `notes/c` with no extension, the zero-length `empty.txt`, `_tmp/d.pdf`, `.keep`, and the zero-length directory marker `scans/`
* *WHEN* a query selects every column
* *THEN* the query SHALL return one row each for `a.pdf`, `scans/b.PNG`, `notes/c`, and `empty.txt`, and `_tmp/d.pdf`, `.keep`, and `scans/` SHALL be absent, by the any-file-at-any-depth pattern of `direct-storage/parquet-directory-seam-file-listing`
* *AND* each row SHALL carry the object key relative to `base-location` in `FILE_PATH`, the object's byte size in `FILE_SIZE`, and its last-modified instant from the listing, in UTC, in `LAST_MODIFIED`
* *AND* `CONTENT_TYPE` SHALL be the media type of the file extension, compared without regard to case, such as `application/pdf` for `a.pdf` and `image/png` for `scans/b.PNG`, and `application/octet-stream` for `notes/c` and for an unknown extension
* *AND* an HTTP `GET` of each row's `FILE_URL` from a UDF on the Exasol cluster SHALL return the object's bytes, so a scalar UDF that fetches `FILE_URL` returns `FILE_SIZE` for each row, 0 for `empty.txt`
* *AND* the scan MUST NOT read any object's bytes

### Scenario: FILE_URL expires after FILE_URL_EXPIRY

* *GIVEN* a file table on S3-compatible storage and `ALTER VIRTUAL SCHEMA ... SET FILE_URL_EXPIRY = '60'`
* *WHEN* a query reads `FILE_URL`, and a `GET` of it is sent within 60 seconds and again more than 60 seconds after the query
* *THEN* the first `GET` SHALL return the object's bytes and the storage SHALL refuse the second
* *AND* with `FILE_URL_EXPIRY` absent, the URL's signed expiry SHALL be 3600 seconds after signing

### Scenario: An ADLS file table's URL carries the vended SAS

* *GIVEN* a file table on ADLS Gen2, for which Lakekeeper vends a SAS
* *WHEN* a query reads `FILE_URL` for the object `a.pdf`
* *THEN* `FILE_URL` SHALL be the blob endpoint URL of `a.pdf` in the table's filesystem, built from the account, endpoint, and filesystem of the sealed ADLS storage, followed by `?` and the vended SAS
* *AND* `FILE_URL` SHALL be the same whatever `FILE_URL_EXPIRY` holds

### Scenario: A filter on a file attribute drops files before the scan

* *GIVEN* a file table and a native Exasol copy of its rows without `FILE_URL`
* *WHEN* a query filters on `FILE_PATH` with `LIKE '%.pdf'`, on `FILE_SIZE` with `<`, on `LAST_MODIFIED` with `>=`, on `CONTENT_TYPE` with `=`, and on their combinations under `AND`, `OR`, and `NOT`
* *THEN* the query SHALL return the rows, apart from `FILE_URL`, that the same query returns on the native copy
* *AND* the adapter SHALL drop each file the filter rejects before it shards the file list, evaluating the filter as `file-pruning/partition-predicate-declared-types` evaluates a Hive partition predicate, so the scan signs no URL for a dropped file
* *AND* a conjunct over `FILE_URL` SHALL drop no file at plan time and SHALL apply in the scan

### Scenario: A file table answers every pushdown shape as a native copy does

* *GIVEN* a file table, an Iceberg table of the same namespace whose rows name file paths, and a native Exasol copy of the file table's rows without `FILE_URL`
* *WHEN* queries read the file table as a row scan, a top-N on `FILE_SIZE`, a grouped aggregate of `COUNT(*)` and `SUM(FILE_SIZE)` by `CONTENT_TYPE`, a `COUNT(DISTINCT FILE_PATH)`, an inner join with the Iceberg table on the file path, and the input of a scalar UDF that fetches `FILE_URL` and returns the byte count
* *THEN* each query SHALL return the rows, apart from `FILE_URL`, that the same query returns on the native copy
* *AND* the scalar UDF SHALL return each file's `FILE_SIZE`
* *AND* the file table MUST NOT be a join's broadcast dimension, so a join takes the file table's own fan-out or the unaccelerated wrapper

### Scenario: FILE_URL and the pushdown SQL never expose a signing secret

* *GIVEN* a file table on S3-compatible storage
* *WHEN* a query reads `FILE_URL`
* *THEN* `FILE_URL` SHALL carry only the access key ID, session token, expiry, and signature that SigV4 query authentication needs, and MUST NOT contain the secret access key
* *AND* the pushdown SQL that `EXPLAIN VIRTUAL` shows MUST NOT contain a `FILE_URL` or a vended credential value
