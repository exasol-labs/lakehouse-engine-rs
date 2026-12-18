# Plan: add-lakekeeper-file-tables

## Summary

A `LAKEKEEPER` virtual schema exposes each generic table of a non-tabular format, such as `pdf` or `png`, as a file table whose rows are the base64 chunks of the files under its base location. A UDF in any Exasol script language groups a file's rows by `FILE_PATH`, decodes them, and processes the file further, for example with OCR.

## Context

- Lakekeeper's generic-table `format` is an opaque string, and a load answers only `base-location`, `doc`, and vended credentials; no file list exists in the catalog.
- The adapter reads only `delta` and `parquet` generic tables today and skips every other format as not readable (`crates/lakehouse-engine/src/adapter/lakekeeper_generic.rs`, `GenericFormat` in `adapter/table_identity.rs`).
- Exasol has no binary large object type, a `VARCHAR` holds at most 2,000,000 characters, and a UDF can emit no `HASHTYPE`, so file bytes must travel as text rows.
- No Iceberg table spec or Delta Lake protocol section governs a file table: its files are not table data files. The governing contract is Lakekeeper's Generic Table API, already followed by `catalog/lakekeeper-generic-tables`.
- The scan already fills per-file partition values through DataFusion's partition columns (ADR `partition-columns-via-datafusion-native-mechanism`) and prunes files by a parsed filter over partition values (ADR `pruning-paths-share-one-parsed-filter`), which a file table's attributes reuse.
- The scan spec stays format-neutral (`AGENTS.md` § Architecture rules); a chunk size in the scan spec's tuning selects the raw-chunk source, so the scan dispatches on field content and not on format identity.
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
- New virtual schema property `FILE_CHUNK_SIZE` (bytes, 1024 to 1500000, default 1048576).
- Identifier note `format` gains the value `files`. Existing `delta` and `parquet` notes are unchanged.
- `specs/mission.md` Core Capability 8, Lakekeeper bullet, needs "and other generic tables as file tables" when the plan is recorded.
- Docs: `docs/catalogs.md` (file tables), `docs/tuning.md` (`FILE_CHUNK_SIZE`), a new `docs/file-tables.md` with the Rust SET UDF recipe, linked from `docs/index.md`.
- No breaking change for Iceberg, Delta, or Parquet tables.

## Dependencies

- `object_store` 0.14 `GetOptions` with `if_match` and `range` for conditional chunk reads (already a workspace dependency).
- `base64` 0.22, already in `Cargo.lock` transitively, becomes a direct dependency of `lakehouse-engine` in `[workspace.dependencies]`.

## Implementation Notes

- `GenericFormat` gains `Files`; `of_catalog` maps every non-empty format except `iceberg`, `delta`, and `parquet` to it. `encode_identifier_note` writes `files`.
- The Lakekeeper client declares a file table's seven columns as fixed `LogicalField`s and column notes, reading no object.
- A file-table reader in `adapter/pushdown/format/` lists the base location through the Parquet directory seam's new any-file-at-any-depth pattern, prunes with the shared Hive partition predicate over the four file attributes, and writes `LAST_MODIFIED` and `CONTENT_TYPE` as partition values and the ETag as `FileEntry.version`.
- `CommonScanSpec` gains `file_chunk_size: Option<u64>` beside `partition_columns`; `FileEntry` gains `version: Option<String>`, omitted from the wire when absent. The scan builds a chunk table provider for a leg with a chunk size: chunk rows generated from the planned size, `FILE_PATH` and `FILE_SIZE` from the entry, each chunk fetched by one ranged `GET` conditional on the version (else `if_unmodified_since`), base64-encoded, one chunk per batch. With `CHUNK` unprojected it fetches nothing.
- The join planner treats a file table as never broadcast-eligible.
- A precondition failure, a not-found answer, or a short read becomes the `changed after the query was planned` user error.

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
| A file table returns each file as base64 chunks | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_table_reads_files_as_base64_chunks` |
| An empty file reads as one row with a NULL chunk | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `empty_file_reads_as_one_null_chunk` |
| A filter on a file attribute drops files before any file is read | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_attribute_filters_drop_files_at_plan_time` |
| A file table answers every pushdown shape as a native copy does | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_table_matches_native_copy_under_every_shape` (joins with the file table on each side, checked with `EXPLAIN VIRTUAL` for no broadcast of it) |
| A file changed after planning fails the query | Integration | `crates/lakehouse-engine/src/scan/file_chunks_tests.rs` (in-memory object store whose object is overwritten, and one where it is deleted, between plan and read; fault injection) | `a_changed_object_fails_the_scan`, `a_deleted_object_fails_the_scan` |
| The file pattern selects the listing depth and the file-name rule | Unit | `crates/lakehouse-engine/src/adapter/parquet_directory_tests.rs` (in-memory store) | existing pattern test, any-file-at-any-depth case added |
| A generic table the adapter cannot read is skipped with its reason | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `unreadable_generic_tables_are_skipped_with_reasons` (updated) |
| A generic table with a fault of its own is skipped and a failing catalog or storage fails the request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `a_refused_generic_load_is_skipped_and_a_failing_storage_fails_the_request` (adds a file table) |
| A generic table is read only with the credential Lakekeeper vends for it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_read_only_with_vended_credentials` (adds a file table) |
| A generic note the virtual schema cannot plan is refused with a refresh hint | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `stale_generic_note_is_refused_with_refresh_hint` (adds a Delta table recreated as `pdf`) |
| Every property the adapter reads is known under every catalog kind | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | existing test at line 175, name list updated |
| A whole-number tuning value is checked against the range of its type | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | existing test at line 279, `FILE_CHUNK_SIZE` bounds added |

Unit tests for pure logic: base64 chunk boundaries and the media-type table in `crates/lakehouse-engine/src/scan/file_chunks_tests.rs`; `GenericFormat::of_catalog` in `crates/lakehouse-engine/src/adapter/table_identity_tests.rs`.

The pushdown-shape test uses a Python SET UDF available in the Docker image's default container to decode chunks; the Rust recipe is checked manually.

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| Lakekeeper File Tables | `make lakekeeper-up`, upload a 3 MB PDF under a prefix, register a generic table of format `pdf` at that prefix, `CREATE VIRTUAL SCHEMA ... CATALOG_KIND = 'LAKEKEEPER'`, then `SELECT FILE_PATH, CHUNK_INDEX, CHUNK_COUNT, LENGTH(CHUNK) FROM <vs>.<table> ORDER BY 1, 2` | Three rows, `CHUNK_COUNT` 3, lengths 1398104, 1398104, and the remainder |
| Lakekeeper File Tables (recipe) | Build and install the Rust SET UDF from `docs/file-tables.md`, then `SELECT <udf>(FILE_PATH, CHUNK_INDEX, CHUNK) FROM <vs>.<table> GROUP BY FILE_PATH` | One row per file whose byte count and SHA-256 equal the uploaded file's |
| Lakekeeper Generic Tables | `ALTER VIRTUAL SCHEMA <vs> REFRESH` over a namespace holding a `lance` generic table | The `lance` table is listed with the seven file-table columns and absent from `SKIPPED_TABLES` |
| Property Value Validation | `ALTER VIRTUAL SCHEMA <vs> SET FILE_CHUNK_SIZE = '1500001'` | Fails with `invalid value '1500001' for 'FILE_CHUNK_SIZE': expected a whole number from 1024 to 1500000` |
| Conditional reads (D4) | Against the Lakekeeper stack's SeaweedFS S3 endpoint, a ranged `GET` with a wrong `If-Match` ETag (`curl -H 'If-Match: "x"' -H 'Range: bytes=0-9'`, signed) | HTTP 412; AWS S3 and ADLS Gen2 stay unverified |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace --lib` | 0 failures |
| E2E local | `make e2e-up test-e2e` | 0 failures |
| E2E Lakekeeper | `make lakekeeper-up test-e2e-lakekeeper` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
