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
  A: (PR review) "Without the property, a link lives as long as the vended credential on both backends."
  Rejected: a lifetime property, which ADLS ignores and the vended session caps; a fixed 3600 seconds.
- Q: object_store cannot derive a per-file SAS from the directory-scoped SAS Lakekeeper vends for ADLS Gen2. What should an ADLS file table's URL be?
  A: "I want compatibility with ADLS": the file's URL followed by the vended SAS.
  Rejected: S3 only; a per-file SAS signed with an account key or Entra ID credential from the CONNECTION.
- Q: (PR review) How is a file table on ADLS kept from handing out writable URLs?
  A: "when the vended SAS allows anything beyond read and list, skip the table at CREATE or REFRESH with a clear reason, and refuse it at query time"
  Rejected: a read-only principal required by the docs alone.
- Q: (PR review) Which joins with a file table may broadcast?
  A: "no broadcast pair may include a file table"
  Rejected: forbidding only the file table as the broadcast side.
- Q: What should be in scope beyond reading file tables?
  A: "Filter pushdown on path, docs/ recipe in Rust"
  Rejected: file tables under `DIRECT_STORAGE`.

## Directions

- [D1] Columns are `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, `CONTENT_TYPE`, `FILE_URL`; the `FILE_` prefix keeps `PATH` and `SIZE` clear of Exasol keywords without quoting.
- [D2] Plan-time pruning evaluates the Hive partition predicate over the four file attributes from the listing; on the wire `LAST_MODIFIED` and `CONTENT_TYPE` are partition columns, recorded outside the file, and the scan fills `FILE_PATH` and `FILE_SIZE` from the entry's path and size. The listing seam keeps each object's last-modified instant from the listing response, beside its size.
- [D3] `CommonScanSpec` gains `file_list: Option<FileListLeg>` beside `partition_columns`, a format-neutral leg kind whose one member is the URL deadline (`url_expires_at_ms: Option<u64>`, the vended expiry); present, it selects the file-list source, which builds one row per file entry and reads no object, so the scan dispatches on the leg's content, not on a table format.
- [D4] An empty file is one row like any other; the URL of a file that changes or disappears after the query reads whatever the object holds when the URL is fetched, so the consumer compares the bytes with `FILE_SIZE` if it needs to.
- [D5] An S3 URL's lifetime runs from signing to the vended credential's stated expiry, capped at the SigV4 maximum of 604800 seconds, and is 3600 seconds when Lakekeeper states no expiry; an expiry at or before signing time fails the query with an error that names the table and says the vended credential expired, because SigV4 needs a lifetime of at least one second; the adapter carries the expiry it already parses (`vended.rs`) into `FileListLeg`.
- [D6] The adapter reads the SAS permissions from its `sp` field; any letter beyond `r` and `l`, or a SAS with no readable `sp`, makes the adapter skip the table at refresh and refuse it at pushdown. The reason names the permission letters, never the SAS.
- [D7] `CONTENT_TYPE` comes from a fixed extension table in the engine, `application/octet-stream` otherwise; no bytes are sniffed and no dependency is added.
- [D8] A generic table reporting no format, or the format `iceberg`, stays skipped; every other format becomes a file table, so a refresh newly lists former `lance` skips.
- [D9] A file table with no file under its base-location is listed with zero rows, because its columns do not come from its files.
- [D10] On ADLS, the URL is built from each file's URI the way the ADLS reader derives account and filesystem from it (the sealed backend holds only `account_name` and the credential): `https://<account>.blob.<suffix>/<filesystem>/<percent-encoded key>?<SAS>`. The SAS is scoped to the base location (`sr=d`), expires about an hour after it is issued, and is the feature spec's scoped exception to vended credentials travelling only sealed.
- [D11] No broadcast pair includes a file table: `register_join_tables` registers both sides through the Parquet reader, which cannot read a file-list leg, and the exclusion keeps the file-list leg off `JoinSpec`.
- [D12] The three text columns are `VARCHAR(2000000) UTF8`, the type the `utf8` tag already maps to, so type mapping needs no bounded-width rule. `FILE_SIZE` is the `LogicalField` `decimal128(18,0)`, not `int64`, which maps to `DECIMAL(20,0)`, so the column and the partition predicate both compare it as `DECIMAL(18,0)`. `LAST_MODIFIED` is a microsecond timestamp with no zone. The scan builds those Arrow types from `FileEntry::size` and from the partition value.
- [D13] A filter on `FILE_URL` is evaluated in the scan over the signed values; a native copy has no `FILE_URL`, so pushdown-parity tests compare every other column.
- [D14] The Azure suite's Lakekeeper ADLS warehouse with SAS vending (`AzureFixture::provision`) proves the nested `GET`; a live probe there showed `sr=d`, `sp=rl` for a `select`-only principal, and `sp=rawdl` for the operator. The read-only arm uses the existing Keycloak client `READER_A`, granted only `select` on that warehouse's file-table namespace, because the operator's SAS is refused.
- [D15] The `FILE_URL` credential exception covers result values on both backends, and the recorded sealed-only sentence narrows to the scan spec and returned SQL; errors and debug output stay credential-free.
- [D16] A file table takes the generic-table permission check through the existing `table.generic` flag, and OPA row filters reach its plan-time pruning through the request's WHERE, so the policy hides files before any URL is signed.
