# Feature: Lakekeeper File Tables

A virtual schema with `CATALOG_KIND = 'LAKEKEEPER'` exposes each generic table of a non-tabular format, such as `pdf` or `png`, as a file table: one row per file under the table's base location, with a presigned `FILE_URL` that reads the file. A scalar UDF in any Exasol script language opens the URL and processes the file, for example with OCR.

## Background

* A file table is a Lakekeeper generic table whose `format` is neither `iceberg`, `delta`, nor `parquet`, compared without regard to case (`catalog/lakekeeper-generic-tables`). Lakekeeper catalogs only its `base-location`, so the adapter lists the objects under that location with the table's storage credential (`catalog/lakekeeper-generic-tables`).
* A file table's columns are fixed and come from no file: `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, `CONTENT_TYPE`, and `FILE_URL`.
* `FILE_URL` is a bearer credential: whoever holds it can read the file until it expires, outside Exasol too. The scan signs it at query time, so it never appears in pushdown SQL.
* On S3-compatible storage a `FILE_URL` is a SigV4 presigned `GET` URL for the one object, signed with the table's storage credential. Signed with a session credential, vended or assumed-role, it carries that session's token in plaintext (`X-Amz-Security-Token`), and the storage refuses it once that session expires, even within its signed lifetime.
* On ADLS Gen2 with the CONNECTION's `account_key`, a `FILE_URL` is a service SAS URL for the one blob, read-only (`sr=b`, `sp=r`) and signed for one hour.
* On ADLS Gen2 under vending, Lakekeeper vends a SAS scoped to the table's base location (`sr=d`), and no per-file SAS can be derived from a SAS. `FILE_URL` is the object's URL followed by the vended SAS, so it reads and lists every file of the table, and it lives as long as that SAS. The adapter admits such a file table only when the SAS permits nothing beyond read and list, so the URL grants no more than a `SELECT` on the table already does. A row filter cannot narrow that SAS, so the adapter refuses a file table read with it that a row filter applies to. A CONNECTION's own `sas_token` may reach beyond the table, so the adapter never puts it into a `FILE_URL`.
* A `FILE_URL` that carries a session token or the vended SAS is a scoped exception to vended and assumed-role credentials travelling only inside the sealed envelope (`storage-access/scan-spec-credential-reference`). The exception covers `FILE_URL` values in query results only, never the scan spec, the pushdown SQL, an error, or the scan's debug output.

## Scenarios

### Scenario: A generic table of another format is listed as a file table

* *GIVEN* a `LAKEKEEPER` virtual schema and vending, over a namespace that holds an Iceberg table, a generic table of format `pdf` whose `base-location` holds objects, and a generic table of format `files` whose `base-location` holds no object
* *WHEN* `createVirtualSchema` completes
* *THEN* the response SHALL list both generic tables as file tables, each named by the rule that names an Iceberg table (`vs-adapter/create-virtual-schema`)
* *AND* each file table SHALL declare, in this order, `FILE_PATH VARCHAR(2000000) UTF8`, `FILE_SIZE DECIMAL(18,0)`, `LAST_MODIFIED` as the `TIMESTAMP` that `scan-types/type-mapping-timestamp-precision` declares for a microsecond timestamp, `CONTENT_TYPE VARCHAR(2000000) UTF8`, and `FILE_URL VARCHAR(2000000) UTF8`, with `FILE_SIZE` and `LAST_MODIFIED` not nullable and the character columns nullable, as `vs-adapter/column-nullability` reports every character column
* *AND* the table without objects SHALL be listed and SHALL return no row
* *AND* each file table's identifier note SHALL be `{"name": <dotted catalog identifier>, "format": "files"}`, and its comment SHALL be the table's `doc`
* *AND* the adapter MUST NOT read any object's bytes or the generic table's `schema` field to declare a file table

### Scenario: A file table returns one row per file with a URL that reads it

* *GIVEN* a file table on S3-compatible storage whose `base-location` holds `a.pdf` of 2500000 bytes, `scans/b.PNG` of 10 bytes, `notes/c` with no extension, the zero-length `empty.txt`, `my scan#1 é.pdf`, `_tmp/d.pdf`, `.keep`, and the zero-length directory marker `scans/`
* *WHEN* a query selects every column
* *THEN* the query SHALL return one row each for `a.pdf`, `scans/b.PNG`, `notes/c`, and `my scan#1 é.pdf`, and `_tmp/d.pdf`, `.keep`, `empty.txt`, and `scans/` SHALL be absent, by the any-file-at-any-depth pattern of `direct-storage/parquet-directory-seam-file-listing`, which excludes every zero-length object
* *AND* each row SHALL carry the raw object key relative to `base-location` in `FILE_PATH`, with no percent-encoding, so the row of `my scan#1 é.pdf` holds exactly that text, the object's byte size in `FILE_SIZE`, and its last-modified instant from the listing, in UTC, in `LAST_MODIFIED`
* *AND* `CONTENT_TYPE` SHALL be the media type of the file extension, compared without regard to case, such as `application/pdf` for `a.pdf` and `image/png` for `scans/b.PNG`, and `application/octet-stream` for `notes/c` and for an unknown extension
* *AND* an HTTP `GET` of each row's `FILE_URL` from a UDF on the Exasol cluster SHALL return the object's bytes, so a scalar UDF that fetches `FILE_URL` returns `FILE_SIZE` for each row, and the bytes of `my scan#1 é.pdf` for its row
* *AND* the scan MUST NOT read any object's bytes

### Scenario: An S3 FILE_URL is signed for one hour

* *GIVEN* a file table on S3-compatible storage
* *WHEN* a query reads `FILE_URL`
* *THEN* each URL's signed lifetime SHALL be 3600 seconds (`X-Amz-Expires=3600`), whatever expiry Lakekeeper states for the vended credential

### Scenario: An ADLS file table read with an account key gets a URL for each blob

* *GIVEN* a `LAKEKEEPER` virtual schema on ADLS Gen2 whose CONNECTION does not set `use_vended_credentials` and holds the storage account's `account_key`, over a file table whose `base-location` holds `a.pdf` and `b.pdf`
* *WHEN* a query reads `FILE_URL` for `a.pdf`
* *THEN* `FILE_URL` SHALL be `https://<account>.blob.<endpoint suffix>/<filesystem>/<percent-encoded key>` followed by a service SAS with `sr=b` and `sp=r`, valid for 3600 seconds
* *AND* an HTTP `GET` of it SHALL return the bytes of `a.pdf`, and an HTTP `GET` of `b.pdf`'s blob URL with the same SAS SHALL be refused

### Scenario: An ADLS file table read with the CONNECTION's SAS is refused

* *GIVEN* a `LAKEKEEPER` virtual schema on ADLS Gen2 whose CONNECTION does not set `use_vended_credentials` and holds a `sas_token` instead of an `account_key`
* *WHEN* `createVirtualSchema` or a refresh lists a file table, and when a query reads a file table listed earlier
* *THEN* the refresh SHALL skip the file table with a `SKIPPED_TABLES` reason that states a file table on ADLS needs an account key or vended credentials in the CONNECTION, and the query SHALL fail with that reason and the table's name, before the scan signs any URL
* *AND* neither the reason nor the error SHALL contain the SAS

### Scenario: An ADLS file table's URL carries the vended SAS

* *GIVEN* a file table on ADLS Gen2 under vending, read by a principal that holds only `select` in Lakekeeper, whose `base-location` holds `scans/2026/a.pdf`
* *WHEN* a query reads `FILE_URL` for `scans/2026/a.pdf`
* *THEN* `FILE_URL` SHALL be `https://<account>.blob.<endpoint suffix>/<filesystem>/<percent-encoded key>`, with the account, endpoint suffix, filesystem, and key taken from the file's URI as the ADLS reader takes them, followed by `?` and the vended SAS
* *AND* an HTTP `GET` of it from a UDF on the Exasol cluster SHALL return the object's bytes

### Scenario: An ADLS file table whose SAS permits writes is refused

* *GIVEN* a `LAKEKEEPER` virtual schema on ADLS Gen2 under vending whose principal holds write grants, so its vended SAS permits more than read (`r`) and list (`l`), such as `sp=rawdl`, or a vended SAS with no `sp` field or with an `sp` value holding a character that is not a SAS permission letter
* *WHEN* `createVirtualSchema` or a refresh lists a file table, and when a query reads a file table listed under a read-only principal whose grants later gained writes
* *THEN* the refresh SHALL skip the file table, with a `SKIPPED_TABLES` reason that states the vended SAS permits more than read and list, or that its permissions cannot be read, and that a file table on ADLS needs a read-only principal
* *AND* the query SHALL fail with that reason and the table's name, before the scan signs any URL
* *AND* neither the reason nor the error SHALL contain the SAS or its signature

### Scenario: A filter on a file attribute drops files before the scan

* *GIVEN* a file table and a native Exasol copy of its rows without `FILE_URL`
* *WHEN* a query filters on `FILE_PATH` with `LIKE '%.pdf'`, on `FILE_SIZE` with `<`, on `LAST_MODIFIED` with `>=`, on `CONTENT_TYPE` with `=`, and on their combinations under `AND`, `OR`, and `NOT`
* *THEN* the query SHALL return the rows, apart from `FILE_URL`, that the same query returns on the native copy
* *AND* the adapter SHALL drop each file the filter rejects before it shards the file list, evaluating the filter as `file-pruning/partition-predicate-declared-types` evaluates a Hive partition predicate, so the scan signs no URL for a dropped file
* *AND* a conjunct over `FILE_URL` SHALL drop no file at plan time and SHALL apply in the scan
* *AND* an OPA row filter on a file attribute (`access-control/opa-row-filters`) SHALL drop files as a user's filter does, so the scan signs no URL for a file the policy hides

### Scenario: A file table is permission-checked as a generic table

* *GIVEN* a `LAKEKEEPER` virtual schema with a file table, whose CONNECTION payload sets `permission_check` to `LAKEKEEPER` or `OPA_TRINO`
* *WHEN* a user whose principal holds no read grant on the file table, or whom the OPA policy denies it, queries it
* *THEN* the query SHALL be refused as a query on a Delta or Parquet generic table is refused, before the scan signs any URL
* *AND* no `FILE_URL` SHALL reach that user

### Scenario: An ADLS file table under a row filter is refused

* *GIVEN* a `LAKEKEEPER` virtual schema whose CONNECTION payload sets `permission_check` to `OPA_TRINO` and `opa_row_filters_uri`, and a file table on ADLS Gen2 under vending for which OPA returns a row filter for the querying user
* *WHEN* the user queries the file table
* *THEN* the query SHALL fail with an error that names the table and states that the vended SAS covers the table's whole base location, before the scan signs any URL
* *AND* the same row filter on a file table on S3-compatible storage, or on ADLS Gen2 read with the CONNECTION's `account_key`, SHALL drop the files it hides, and the scan SHALL sign no URL for them

### Scenario: A file table answers every pushdown shape as a native copy does

* *GIVEN* a file table, an Iceberg table of the same namespace whose rows name file paths, and a native Exasol copy of the file table's rows without `FILE_URL`
* *WHEN* queries read the file table as a row scan, a top-N on `FILE_SIZE`, a grouped aggregate of `COUNT(*)` and `SUM(FILE_SIZE)` by `CONTENT_TYPE`, a `COUNT(DISTINCT FILE_PATH)`, an inner join with the Iceberg table on the file path, and the input of a scalar UDF that fetches `FILE_URL` and returns the byte count
* *THEN* each query SHALL return the rows, apart from `FILE_URL`, that the same query returns on the native copy
* *AND* the scalar UDF SHALL return each file's `FILE_SIZE`
* *AND* no broadcast pair SHALL include a file table, in either direction, so a join with a file table takes each table's own fan-out or the unaccelerated wrapper

### Scenario: FILE_URL and the pushdown SQL never expose a signing secret

* *GIVEN* a file table on S3-compatible storage
* *WHEN* a query reads `FILE_URL`
* *THEN* `FILE_URL` SHALL carry only the access key ID, session token, expiry, and signature that SigV4 query authentication needs, and MUST NOT contain the secret access key
* *AND* the pushdown SQL that `EXPLAIN VIRTUAL` shows MUST NOT contain a `FILE_URL` or a vended credential value
* *AND* the scan's debug output at `%udf_debug_level debug`, and every error the adapter or the scan raises for a file table, on S3 or ADLS, MUST NOT contain a `FILE_URL`, a SAS, a session token, or a signature
