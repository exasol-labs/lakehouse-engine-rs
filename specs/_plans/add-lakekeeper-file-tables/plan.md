# Plan: add-lakekeeper-file-tables

## Summary

A `LAKEKEEPER` virtual schema exposes each generic table of a non-tabular format, such as `pdf` or `png`, as a file table with one row per file under its base location and a presigned `FILE_URL`. A scalar UDF in any Exasol script language fetches the URL and processes the file, for example with OCR.

## Context

- Lakekeeper's generic-table `format` is an opaque string, and a load answers only `base-location`, `doc`, and vended credentials; no file list exists in the catalog.
- The adapter reads only `delta` and `parquet` generic tables today and skips every other format as not readable (`crates/lakehouse-engine/src/adapter/lakekeeper_generic.rs`, `GenericFormat` in `adapter/table_identity.rs`).
- Exasol has no binary large object type and a `VARCHAR` holds at most 2,000,000 characters, so the file's bytes do not travel through Exasol: the UDF fetches them over HTTP from the URL.
- `object_store` 0.14 implements `Signer` for `AmazonS3`, which presigns with session credentials. Its `MicrosoftAzure` signer refuses a SAS credential (`SASforSASNotSupported`), and Lakekeeper vends ADLS Gen2 access as a directory-scoped SAS (`crates/lakekeeper/src/service/storage/az/mod.rs`, `build_directory_sas`, read and list, default 3600 s), so an ADLS URL reuses the vended SAS.
- No Iceberg table spec or Delta Lake protocol section governs a file table: its files are not table data files. The governing contract is Lakekeeper's Generic Table API, already followed by `catalog/lakekeeper-generic-tables`.
- The scan already fills per-file partition values through DataFusion's partition columns (ADR `partition-columns-via-datafusion-native-mechanism`) and prunes files by a parsed filter over partition values (ADR `pruning-paths-share-one-parsed-filter`), which a file table's attributes reuse.
- The scan spec stays format-neutral (`AGENTS.md` § Architecture rules); a URL expiry in a leg's `CommonScanSpec` selects the file-list source, so the scan dispatches on field content and not on format identity.
- ADLS `FILE_URL`s are proven only as composed URLs: no Lakekeeper warehouse on ADLS Gen2 exists in the test suites, so a live `GET` stays unverified until a follow-up stack exists (#TBD).
- Issue: (#TBD). AGENTS.md requires a human-opened issue before implementation.
- Architecture delta: `architecture.md` in this plan directory.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| Lakekeeper File Tables | NEW | `catalog/lakekeeper-file-tables/spec.md` |
| Lakekeeper Generic Tables | CHANGED | `catalog/lakekeeper-generic-tables/spec.md` |
| Virtual Schema Property Name Validation | CHANGED | `vs-properties/property-name-validation/spec.md` |
| Virtual Schema Property Value Validation | CHANGED | `vs-properties/property-value-validation/spec.md` |
| Parquet Directory Seam: File Listing | CHANGED | `direct-storage/parquet-directory-seam-file-listing/spec.md` |

## Impact

- New: under `CATALOG_KIND = 'LAKEKEEPER'`, every generic table whose format is not `iceberg`, `delta`, or `parquet` becomes a queryable file table after the next `CREATE` or `REFRESH`.
- Behavior change: a generic table that a refresh used to skip as `not readable` (for example `lance`) is listed as a file table. A table reporting no format, or `iceberg`, stays skipped with a new reason text.
- New virtual schema property `FILE_URL_EXPIRY` (seconds, 60 to 604800, default 3600; no effect on ADLS).
- Security: a user who can `SELECT` a file table receives bearer URLs that read its files outside Exasol until they expire. On ADLS the URL carries the vended SAS, with the vended permissions on the whole table directory: read and list for a read-only principal, write and delete too for a principal Lakekeeper grants them.
- Identifier note `format` gains the value `files`. Existing `delta` and `parquet` notes are unchanged.
- `specs/mission.md` Core Capability 8, Lakekeeper bullet, needs "and other generic tables as file tables with presigned URLs" when the plan is recorded, and its Credentials bullet the ADLS SAS exception.
- Docs: `docs/catalogs.md` (file tables), `docs/tuning.md` (`FILE_URL_EXPIRY`), `docs/security.md` (bearer URLs, and a read-only Lakekeeper principal for ADLS file tables), a new `docs/file-tables.md` with the Rust scalar UDF recipe and the same read-only-principal requirement, linked from `docs/index.md`.
- No breaking change for Iceberg, Delta, or Parquet tables.

## Dependencies

- `object_store` 0.14 `signer::Signer` for `AmazonS3` (already a workspace dependency with the `aws` feature).

## Implementation Notes

- `GenericFormat` gains `Files`; `of_catalog` maps every non-empty format except `iceberg`, `delta`, and `parquet` to it. `encode_identifier_note` writes `files`.
- The Lakekeeper client declares a file table's five columns as fixed `LogicalField`s and column notes, reading no object.
- A file-table reader in `adapter/pushdown/format/` lists the base location through the Parquet directory seam's new any-file-at-any-depth pattern, prunes with the shared Hive partition predicate over the four file attributes, and writes `LAST_MODIFIED` and `CONTENT_TYPE` as partition values.
- `CommonScanSpec` gains `file_url_expiry_secs: Option<u64>` beside `partition_columns`. For a leg with it, the scan builds a `MemTable` with one row per assigned `FileEntry` (path, size, partition values, `FILE_URL`) and runs the pushed plan over it, so filters, top-N, and aggregates keep their existing execution. S3 URLs come from `AmazonS3::signed_urls` over the store the sealed credential resolves; ADLS URLs are the object's blob URL with the vended SAS appended.
- The join planner treats a file table as never broadcast-eligible.

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Function | `unreadable_format` in `crates/lakehouse-engine/src/adapter/lakekeeper_generic.rs` | The `not readable; readable formats are delta and parquet` text no longer exists; only the no-format and `iceberg` reasons remain |
| Test | `crates/lakehouse-engine/src/adapter/adapter_tests.rs` (`lance` not-readable assertions near lines 811 and 838) | `lance` is now a file table |

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| A generic table of another format is listed as a file table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_tables_are_listed_with_fixed_columns` |
| A file table returns one row per file with a URL that reads it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_table_rows_carry_urls_that_read_each_file` |
| FILE_URL expires after FILE_URL_EXPIRY | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_url_expires_after_file_url_expiry` (waits 61 s) |
| An ADLS file table's URL carries the vended SAS | Unit | `crates/lakehouse-engine/src/scan/file_list_tests.rs` | `adls_file_url_appends_the_vended_sas` |
| A filter on a file attribute drops files before the scan | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_attribute_filters_drop_files_at_plan_time` |
| A file table answers every pushdown shape as a native copy does | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_table_matches_native_copy_under_every_shape` (joins with the file table on each side, checked with `EXPLAIN VIRTUAL` for no broadcast of it) |
| FILE_URL and the pushdown SQL never expose a signing secret | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_url_and_pushdown_sql_hold_no_secret` |
| The file pattern selects the listing depth and the file-name rule | Unit | `crates/lakehouse-engine/src/adapter/parquet_directory_tests.rs` (in-memory store) | existing pattern test, any-file-at-any-depth case added |
| A generic table the adapter cannot read is skipped with its reason | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `unreadable_generic_tables_are_skipped_with_reasons` (updated) |
| A generic table with a fault of its own is skipped and a failing catalog or storage fails the request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `a_refused_generic_load_is_skipped_and_a_failing_storage_fails_the_request` (adds a file table) |
| A generic table is read only with the credential Lakekeeper vends for it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_read_only_with_vended_credentials` (adds a file table) |
| A generic note the virtual schema cannot plan is refused with a refresh hint | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `stale_generic_note_is_refused_with_refresh_hint` (adds a Delta table recreated as `pdf`) |
| Every property the adapter reads is known under every catalog kind | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | existing test at line 175, name list updated |
| A whole-number tuning value is checked against the range of its type | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | existing test at line 279, `FILE_URL_EXPIRY` bounds added |

Unit tests for pure logic: the media-type table and the ADLS URL composition in `crates/lakehouse-engine/src/scan/file_list_tests.rs`; `GenericFormat::of_catalog` in `crates/lakehouse-engine/src/adapter/table_identity_tests.rs`.

The E2E tests fetch `FILE_URL` with a Python scalar UDF (`urllib`) from the Docker image's default container; the Rust recipe is checked manually. The URL host is the storage endpoint the scan uses, which the Exasol container already reaches.

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| Lakekeeper File Tables | `make lakekeeper-up`, upload a 3 MB PDF under a prefix, register a generic table of format `pdf` at that prefix, `CREATE VIRTUAL SCHEMA ... CATALOG_KIND = 'LAKEKEEPER'`, then `SELECT FILE_PATH, FILE_SIZE, CONTENT_TYPE, FILE_URL FROM <vs>.<table>` and `curl -o /tmp/f.pdf '<FILE_URL>'` from the host | One row; `curl` writes a file whose SHA-256 equals the uploaded file's |
| Lakekeeper File Tables (recipe) | Build and install the Rust scalar UDF from `docs/file-tables.md`, then `SELECT FILE_PATH, <udf>(FILE_URL) FROM <vs>.<table>` | One row per file whose byte count and SHA-256 equal the uploaded file's |
| Lakekeeper File Tables (ADLS) | A Lakekeeper warehouse on ADLS Gen2 with SAS vending, a `pdf` generic table, then `curl` of its `FILE_URL` | The file's bytes; unverified until such a warehouse exists |
| Lakekeeper Generic Tables | `ALTER VIRTUAL SCHEMA <vs> REFRESH` over a namespace holding a `lance` generic table | The `lance` table is listed with the five file-table columns and absent from `SKIPPED_TABLES` |
| Property Value Validation | `ALTER VIRTUAL SCHEMA <vs> SET FILE_URL_EXPIRY = '604801'` | Fails with `invalid value '604801' for 'FILE_URL_EXPIRY': expected a whole number from 60 to 604800` |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace --lib` | 0 failures |
| E2E local | `make e2e-up test-e2e` | 0 failures |
| E2E Lakekeeper | `make lakekeeper-up test-e2e-lakekeeper` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
