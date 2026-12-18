# Intent: add-lakekeeper-file-tables

## Interview

- Q: Lakekeeper stores only a generic table's base-location, not a list of files. Where should the file list come from?
  A: Engine lists storage: the adapter lists every object under base-location with the vended credential, reusing the Parquet directory seam's listing rules.
  Rejected: a manifest in the generic table's properties.
- Q: How should a file's bytes reach a UDF, given VARCHAR holds at most 2,000,000 characters and Exasol has no BLOB?
  A: "expose a FILE_URL with a presign url, instead of chunks in base64; with the signed url, the UDF that has to do something with the data can be a scalar UDF that just opens a url"
  Rejected: base64 chunk rows reassembled by a SET UDF; whole file in one cell.
- Q: Which generic tables should be read as file tables?
  A: Every other format: any format except iceberg, delta, and parquet is exposed as a file table, `lance` included.
  Rejected: one reserved format name; a property allow-list.
- Q: Which columns should a file table declare?
  A: path, size and last_modified, content_type, plus the file URL.
- Q: Where should the presigned URL be created?
  A: Scan UDF: it signs each file at query time with the sealed vended credential, so the URL never appears in pushdown SQL or `EXPLAIN VIRTUAL`.
  Rejected: the adapter signing at pushdown time and inlining the rows as literal SQL.
- Q: How long should a URL stay valid?
  A: A property `FILE_URL_EXPIRY` in seconds, default 3600.
  Rejected: a fixed 3600 seconds.
- Q: object_store cannot derive a per-file SAS from the directory-scoped SAS Lakekeeper vends for ADLS Gen2. What should an ADLS file table's URL be?
  A: "I want compatibility with ADLS": the file's URL followed by the vended SAS.
  Rejected: S3 only; a per-file SAS signed with an account key or Entra ID credential from the CONNECTION.
- Q: What should be in scope beyond reading file tables?
  A: "Filter pushdown on path, docs/ recipe in Rust"
  Rejected: file tables under `DIRECT_STORAGE`.

## Directions

- [D1] Columns are `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, `CONTENT_TYPE`, `FILE_URL`; the `FILE_` prefix keeps `PATH` and `SIZE` clear of Exasol keywords without quoting.
- [D2] Plan-time pruning evaluates the Hive partition predicate over the four file attributes from the listing; on the wire `LAST_MODIFIED` and `CONTENT_TYPE` are partition columns, recorded outside the file, and the scan fills `FILE_PATH` and `FILE_SIZE` from the entry's path and size.
- [D3] `CommonScanSpec` gains a URL expiry beside `partition_columns`, describing its own leg; present, it selects the file-list source, which builds one row per file entry and reads no object, so the scan dispatches on the leg's content, not on a table format.
- [D4] An empty file is one row like any other; the URL of a file that changes or disappears after the query reads whatever the object holds when the URL is fetched, so the consumer compares the bytes with `FILE_SIZE` if it needs to.
- [D5] `FILE_URL_EXPIRY` accepts 60 to 604800 seconds: 604800 is the SigV4 presign maximum, and 60 leaves a UDF time to fetch the URL.
- [D6] On S3, the URL also stops working when the vended session credential expires; the plan does not extend it, and `docs/file-tables.md` states it.
- [D7] `CONTENT_TYPE` comes from a fixed extension table in the engine, `application/octet-stream` otherwise; no bytes are sniffed and no dependency is added.
- [D8] A generic table reporting no format, or the format `iceberg`, stays skipped; every other format becomes a file table, so a refresh newly lists former `lance` skips.
- [D9] A file table with no file under its base-location is listed with zero rows, because its columns do not come from its files.
- [D10] On ADLS, the URL is the object's blob endpoint URL followed by the vended SAS query string. The SAS carries the vended permissions on the whole table directory, which include write and delete for a principal with those grants in Lakekeeper, so `docs/file-tables.md` and `docs/security.md` require a read-only principal for ADLS file tables; the SAS ignores `FILE_URL_EXPIRY`; the feature spec records this as a scoped exception to vended credentials travelling only sealed.
- [D11] A file table is never a join's broadcast dimension: its rows come from the file-list source, not a Parquet scan the join planner can build on, and it keeps the URL expiry off `JoinSpec`.
- [D12] The three text columns are `VARCHAR(2000000) UTF8`, the type the `utf8` tag already maps to, so type mapping needs no bounded-width rule.
- [D13] A filter on `FILE_URL` is evaluated in the scan over the signed values; a native copy has no `FILE_URL`, so pushdown-parity tests compare every other column.
- [D14] That the vended directory SAS authorizes a `GET` of a nested object through the blob endpoint is unverified: no Lakekeeper warehouse on ADLS Gen2 exists in the test suites. A Lakekeeper-on-ADLS stack is a follow-up (#TBD).
