# Tasks: add-lakekeeper-file-tables

## Listing seam
- [x] T1. `FilePattern::AnyFileAtAnyDepth` and `ListedFile::last_modified`: any name at any depth, zero-length objects kept, an S3 directory marker (a zero-length key ending in `/`) dropped; unit tests in `parquet_directory_tests.rs` (seam delta scenario)

## Catalog and identity
- [x] T2. `TableFormat::Files`, `GenericFormat::Files`, `GenericFormat::of_catalog` maps every non-empty format except `iceberg`, `delta`, `parquet` to it; identifier note `format: "files"`; `TableIdentifier::file_table` read from the note (table_identity tests)
- [x] T3. Skip reasons: `generic table reports no format` and the `iceberg` reason; remove `unreadable_format` and the `lance` not-readable assertions (Dead Code Removal; generic-tables delta "cannot read")
- [x] T4. `LoadedGenericTable` exposes the vended expiry; the ADLS SAS `sp` check (beyond `r`/`l`, absent, or unreadable refuses) with unit tests; `open_generic` refuses a writable ADLS file table
- [x] T5. CREATE declares a file table's five fixed columns (`FILE_PATH`, `FILE_SIZE decimal128(18,0)`, `LAST_MODIFIED` µs timestamp as partition 0, `CONTENT_TYPE` as partition 1, `FILE_URL`), comment from `doc`, no object read

## Pushdown
- [x] T6. `FileListLeg { table, url_expires_at_ms }` on `PlannedFiles`, `ResolvedScan`, and `CommonScanSpec`; serde round-trip unit test
- [x] T7. File-table reader in `adapter/pushdown/format/file_table.rs`: lists with `AnyFileAtAnyDepth`, writes `LAST_MODIFIED` and `CONTENT_TYPE` partition values, prunes with `PartitionPredicate` over the four attributes; media-type table; stale-note check (note `files` vs load format) with refresh hint
- [x] T8. The join planner drops every broadcast pair that includes a file-list leg (joins tests)

## Scan
- [x] T9. URL signing: S3 presign lifetime (vended expiry, 604800 cap, 3600 default, expired fails naming the table) and ADLS URL composition (blob endpoint, per-segment encoding, SAS appended); unit tests in `scan/file_list_tests.rs`
- [x] T10. File-list source in `ScanSource::register`: one `MemTable` row per assigned `FileEntry`, raw `FILE_PATH`, no object read, no URL or credential in errors or debug output

## E2E
- [x] T11. Harness: `lakekeeper_authz` and `lakekeeper_generic` under `azure-e2e`, `script_output` under `lakekeeper-e2e`, `grant_select_on_warehouse`
- [x] T12. `e2e_lakekeeper/file_tables.rs`: listed with fixed columns; rows and URLs read each file; S3 URL lifetime; attribute filters prune; every pushdown shape matches a native copy with no broadcast of a file table; no secret in URL, pushdown SQL, or debug output
- [x] T13. `generic_tables.rs` updates: skip reasons, a refused load and failing storage with a file table, vended-only reads with a file table, stale note (Delta recreated as `pdf`), permission check covers a file table; `opa.rs` file table with a row filter on `FILE_PATH`
- [x] T14. Azure: `adls_file_url_reads_a_nested_file`, `adls_file_table_with_writable_sas_is_refused`

## Docs
- [x] T15. `docs/catalogs.md`, `docs/query-guide.md`, `docs/security.md`, new `docs/file-tables.md` (Rust scalar UDF recipe), `docs/index.md`

## Verification
- [x] T16. Checklist: build, unit tests, local E2E, Lakekeeper E2E, Azure E2E, lint, format; manual checks
