# Intent: add-lakekeeper-file-tables

## Interview

- Q: Lakekeeper stores only a generic table's base-location, not a list of files. Where should the file list come from?
  A: Engine lists storage: the adapter lists every object under base-location with the vended credential, reusing the Parquet directory seam's listing rules.
  Rejected: a manifest in the generic table's properties.
- Q: How should a file's bytes reach Exasol, given VARCHAR holds at most 2,000,000 characters and Exasol has no BLOB?
  A: Chunked rows: one row per chunk (path, chunk index, chunk content), so any file size works and a SET UDF grouped by path reassembles the file.
  Rejected: whole file in one cell; signed URL only.
- Q: How should the content column encode the bytes?
  A: "base64 - but all UDFs should be able to read it not only Python"
  Rejected: lowercase hex.
- Q: Which generic tables should be read as file tables?
  A: Every other format: any format except iceberg, delta, and parquet is exposed as a file table, `lance` included.
  Rejected: one reserved format name; a property allow-list.
- Q: Which columns should a file table declare?
  A: path, size and last_modified, chunk_index and chunk_count, content_type, plus the chunk content.
- Q: What should the size of one chunk be?
  A: "optional property with 1MiB as default"
  Rejected: fixed 1 MiB; fixed maximum of about 1.5 MB.
- Q: What should be in scope beyond reading file tables?
  A: "Filter pushdown on path, docs/ recipe in Rust"
  Rejected: file tables under `DIRECT_STORAGE`.
- Q: The scope answer did not pick skipping content reads, yet the plan fetches no file bytes when a query selects no `CHUNK` column; the rows are the same either way. Keep this optimization or drop it?
  A: Keep it: listing-style queries read no file bytes.
  Rejected: always fetching every chunk.
- Q: How should an empty (zero-byte) file appear?
  A: One row with a NULL chunk, chunk index 0 and chunk count 0.
  Rejected: excluded.

## Directions

- [D1] Columns are `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, `CONTENT_TYPE`, `CHUNK_INDEX`, `CHUNK_COUNT`, `CHUNK`; the `FILE_` prefix keeps `PATH` and `SIZE` clear of Exasol keywords without quoting.
- [D2] Plan-time pruning evaluates the Hive partition predicate over all four file attributes from the listing; on the wire `LAST_MODIFIED` and `CONTENT_TYPE` are partition columns, recorded outside the file, and the scan fills `FILE_PATH` and `FILE_SIZE` from the entry's path and size.
- [D11] `FileEntry` gains an optional neutral `version`, the object version the listing saw (the ETag), because no existing field means a version and a partition value would mean an identity-partition field.
- [D3] `CommonScanSpec` gains a chunk size beside `partition_columns`, describing how its own leg's files are read; present, it selects the raw-chunk source, so the scan dispatches on the leg's content, not on a table format.
- [D4] Every chunk read is conditional on the ETag the listing reported, falling back to the last-modified instant, so a file overwritten mid-query fails instead of mixing versions; this assumes S3, SeaweedFS, and ADLS Gen2 honor `If-Match` on ranged reads, verified only for SeaweedFS.
- [D5] `FILE_CHUNK_SIZE` accepts 1024 to 1500000 bytes: 1500000 is the largest size whose base64 text (2000000 characters) fits a `VARCHAR(2000000)` cell, and 1024 bounds the row count.
- [D6] Base64 is the RFC 4648 § 4 standard alphabet with `=` padding and no line breaks, the form every UDF language's standard library or a short Lua function decodes.
- [D7] `CONTENT_TYPE` comes from a fixed extension table in the engine, `application/octet-stream` otherwise; no bytes are sniffed and no dependency is added.
- [D8] A generic table reporting no format, or the format `iceberg`, stays skipped; every other format becomes a file table, so a refresh newly lists former `lance` skips.
- [D9] A file table with no file under its base-location is listed with zero rows, because its columns do not come from its files.
- [D10] A query that projects no `CHUNK` still yields one row per chunk, generated from the planned size.
- [D12] A file table is never a join's broadcast dimension, because every node would hold all its chunks; it keeps its own fan-out, which also keeps the chunk size off `JoinSpec`.
- [D13] The three text columns are `VARCHAR(2000000) UTF8`, the type the `utf8` tag already maps to, so type mapping needs no bounded-width rule.
