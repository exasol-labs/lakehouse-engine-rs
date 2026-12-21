# Plan: add-lakekeeper-file-tables

## Summary

A `LAKEKEEPER` virtual schema exposes each generic table of a non-tabular format, such as `pdf` or `png`, as a file table with one row per file under its base location and a presigned `FILE_URL`. A scalar UDF in any Exasol script language fetches the URL and processes the file, for example with OCR.

## Context

- Lakekeeper's generic-table `format` is an opaque string, and a load answers only `base-location`, `doc`, and vended credentials; no file list exists in the catalog.
- The adapter reads only `delta` and `parquet` generic tables today and skips every other format as not readable (`crates/lakehouse-engine/src/adapter/lakekeeper_generic.rs`, `GenericFormat` in `adapter/table_identity.rs`).
- Exasol has no binary large object type and a `VARCHAR` holds at most 2,000,000 characters, so the file's bytes do not travel through Exasol: the UDF fetches them over HTTP from the URL.
- `object_store` 0.14 implements `Signer` for `AmazonS3`, which presigns with session credentials. Its `MicrosoftAzure` signer refuses a SAS credential (`SASforSASNotSupported`), and Lakekeeper vends ADLS Gen2 access as a SAS scoped to the table's base location (`crates/lakekeeper/src/service/storage/az/mod.rs`, `build_directory_sas`), so an ADLS URL reuses the vended SAS. Its permissions follow the principal's grants: a live probe on the Azure suite's stack showed `sp=rl` for a `select`-only principal and `sp=rawdl` for the operator, each valid about an hour.
- No Iceberg table spec or Delta Lake protocol section governs a file table: its files are not table data files. The governing contract is Lakekeeper's Generic Table API, already followed by `catalog/lakekeeper-generic-tables`.
- The scan already fills per-file partition values through DataFusion's partition columns (ADR `partition-columns-via-datafusion-native-mechanism`) and prunes files by a parsed filter over partition values (ADR `pruning-paths-share-one-parsed-filter`), which a file table's attributes reuse.
- The scan spec stays format-neutral (`AGENTS.md` § Architecture rules); a format-neutral file-list leg kind in a leg's `CommonScanSpec` selects the file-list source, so the scan dispatches on field content and not on format identity.
- The Azure suite already provisions a Lakekeeper warehouse on ADLS Gen2 with SAS vending (`AzureFixture::provision`, `crates/lakehouse-e2e/tests/e2e_azure_test.rs`), which proves ADLS `FILE_URL`s end to end.
- The Parquet directory seam's `ListedFile` carries only path, size, and partition segments (`adapter/parquet_directory.rs`), so it gains the listing's last-modified instant.
- Issue: (#TBD). AGENTS.md requires a human-opened issue before implementation.
- Architecture delta: `architecture.md` in this plan directory.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| Lakekeeper File Tables | NEW | `catalog/lakekeeper-file-tables/spec.md` |
| Lakekeeper Generic Tables | CHANGED | `catalog/lakekeeper-generic-tables/spec.md` |
| Parquet Directory Seam: File Listing | CHANGED | `direct-storage/parquet-directory-seam-file-listing/spec.md` |
| Scan-Spec Credential Reference | CHANGED | `storage-access/scan-spec-credential-reference/spec.md` |

## Impact

- New: under `CATALOG_KIND = 'LAKEKEEPER'`, every generic table whose format is not `iceberg`, `delta`, or `parquet` becomes a queryable file table after the next `CREATE` or `REFRESH`.
- Behavior change: a generic table that a refresh used to skip as `not readable` (for example `lance`) is listed as a file table. A table reporting no format, or `iceberg`, stays skipped with a new reason text.
- A `FILE_URL` lives as long as the vended credential it comes from; no property sets it.
- Security: a user who can `SELECT` a file table receives bearer URLs that read its files outside Exasol until they expire. A URL keeps working after its grant is revoked, until the vended credential expires, because the permission check runs only when the query is planned. Both backends' URLs carry a vended credential in plaintext (the S3 session token, the ADLS SAS), an exception to sealed-only travel that covers result values only, never errors or debug output. On ADLS the URL carries the vended SAS, which reads and lists the whole table directory; an ADLS file table whose SAS permits more is skipped at refresh and refused at query time, so it needs a read-only Lakekeeper principal.
- Identifier note `format` gains the value `files`. Existing `delta` and `parquet` notes are unchanged.
- `specs/mission.md` Core Capability 8, Lakekeeper bullet, needs "and other generic tables as file tables with presigned URLs" when the plan is recorded, and its Credentials bullet the `FILE_URL` exception (the S3 session token and the ADLS SAS in result values).
- Docs: `docs/catalogs.md` (file tables), `docs/query-guide.md` (one broadcast condition: "Neither table is a file table."), `docs/security.md` (bearer URLs; a URL keeps working after its grant is revoked, until the vended credential expires; a read-only Lakekeeper principal for ADLS file tables), a new `docs/file-tables.md` with the Rust scalar UDF recipe, the same read-only-principal requirement, and the note that an OPA row filter on `LAST_MODIFIED` refuses every query of the table, because row filters accept only numeric, string, and boolean columns, linked from `docs/index.md`.
- No breaking change for Iceberg, Delta, or Parquet tables.

## Dependencies

- `object_store` 0.14 `signer::Signer` for `AmazonS3` (already a workspace dependency with the `aws` feature).

## Implementation Notes

- `GenericFormat` gains `Files`; `of_catalog` maps every non-empty format except `iceberg`, `delta`, and `parquet` to it. `encode_identifier_note` writes `files`.
- The Lakekeeper client declares a file table's five columns as fixed `LogicalField`s and column notes, reading no object.
- `ListedFile` gains `last_modified` from `ObjectMeta`, so no per-file request fills `LAST_MODIFIED`.
- The Lakekeeper client refuses an ADLS file table whose vended SAS `sp` field holds a letter beyond `r` and `l`, or is absent or unreadable: a `SKIPPED_TABLES` reason at refresh, the same reason as a query error at pushdown.
- A file-table reader in `adapter/pushdown/format/` lists the base location through the Parquet directory seam's new any-file-at-any-depth pattern, prunes with the shared Hive partition predicate over the four file attributes, and writes `LAST_MODIFIED` and `CONTENT_TYPE` as partition values.
- `CommonScanSpec` gains `file_list: Option<FileListLeg { url_expires_at_ms: Option<u64> }>` beside `partition_columns`, filled from the vended expiry the adapter already parses (`lakehouse-catalog/src/vended.rs`). For a leg with it, the scan builds a `MemTable` with one row per assigned `FileEntry` (path, size, partition values, `FILE_URL`) and runs the pushed plan over it, so filters, top-N, and aggregates keep their existing execution. S3 URLs come from `AmazonS3::signed_urls`, lifetime to the vended expiry (capped at 604800 s, 3600 s without one; an expiry at or before signing fails the query naming the table), over a new `scan-object-store` builder that returns the concrete `AmazonS3` from the same `s3_builder` settings as the reader. ADLS URLs are built from each file's URI as the ADLS reader derives account and filesystem, with the key percent-encoded per segment and the vended SAS appended.
- The join planner rejects every broadcast pair that includes a file table.
- E2E harness: `common/lakekeeper_authz.rs` and `common/lakekeeper_generic.rs` also compile under `azure-e2e`, and `common/script_output.rs` also under `lakekeeper-e2e`. A new public helper in `lakekeeper_authz.rs`, `grant_select_on_warehouse(principal, warehouse_id)`, registers the principal with Lakekeeper and grants it only `select` on that warehouse, because `AuthzFixture` is tied to the local `authz` warehouse and its fixed scopes and `register` is private.
- The scan's file-list source writes no `FILE_URL`, SAS, or session token to its debug log or into an error; an error names the table and the file path only.
- `FILE_SIZE` is `LogicalField` `decimal128(18,0)` and `LAST_MODIFIED` a microsecond timestamp with no zone (D12); the scan builds those Arrow types from `FileEntry::size` and the partition value.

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
| An S3 FILE_URL expires with its vended credential | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `s3_file_url_expires_with_vended_credential` (compares `X-Amz-Date` + `X-Amz-Expires` with the expiry Lakekeeper vends for the table); the no-expiry and already-expired cases in `crates/lakehouse-engine/src/scan/file_list_tests.rs` |
| An ADLS file table's URL carries the vended SAS | Integration | `crates/lakehouse-e2e/tests/e2e_azure_test.rs` (`AzureFixture` vended warehouse; the Keycloak client `READER_A` of `common/lakekeeper_authz.rs`, granted only `select` on that warehouse by the new `grant_select_on_warehouse` helper, and the file-table CONNECTION built from its token) | `adls_file_url_reads_a_nested_file` |
| An ADLS file table whose SAS permits writes is refused | Integration | `crates/lakehouse-e2e/tests/e2e_azure_test.rs` (same warehouse) | `adls_file_table_with_writable_sas_is_refused`: a virtual schema under the operator's CONNECTION lists the table in `SKIPPED_TABLES`; a second virtual schema created under `READER_A`'s CONNECTION, then `ALTER CONNECTION` to the operator's token, fails the query with the reason and the table name; neither text holds the SAS. The no-`sp` and unreadable-`sp` cases are unit tests of the SAS check |
| A filter on a file attribute drops files before the scan | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_attribute_filters_drop_files_at_plan_time` |
| A file table answers every pushdown shape as a native copy does | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_table_matches_native_copy_under_every_shape` (joins with the file table on each side, checked with `EXPLAIN VIRTUAL` for no broadcast of it) |
| A file table is permission-checked as a generic table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs`, `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `permission_check_covers_generic_tables` and `opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind` (each adds a file table: a user without the grant is refused and receives no `FILE_URL`; the OPA test also sets a row filter on `FILE_PATH` and asserts the hidden files return no row) |
| FILE_URL and the pushdown SQL never expose a signing secret | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_url_and_pushdown_sql_hold_no_secret` (also captures the scan's debug output at `%udf_debug_level debug` through `common::script_output::ScriptOutput` and asserts it holds no URL, token, or signature; error texts are checked by the ADLS refusal test and the already-expired unit test) |
| No credential appears in the generated SQL for any query shape | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_url_and_pushdown_sql_hold_no_secret` (the same `EXPLAIN VIRTUAL` assertion over every shape of `file_table_matches_native_copy_under_every_shape`) |
| The file pattern selects the listing depth and the file-name rule | Unit | `crates/lakehouse-engine/src/adapter/parquet_directory_tests.rs` (in-memory store) | existing pattern test, any-file-at-any-depth case and last-modified assertion added |
| A generic table the adapter cannot read is skipped with its reason | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `unreadable_generic_tables_are_skipped_with_reasons` (updated) |
| A generic table with a fault of its own is skipped and a failing catalog or storage fails the request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `a_refused_generic_load_is_skipped_and_a_failing_storage_fails_the_request` (adds a file table) |
| A generic table is read only with the credential Lakekeeper vends for it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_read_only_with_vended_credentials` (adds a file table) |
| A generic note the virtual schema cannot plan is refused with a refresh hint | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `stale_generic_note_is_refused_with_refresh_hint` (adds a Delta table recreated as `pdf`) |

Unit tests for pure logic: the media-type table, the S3 URL lifetime (including an expiry at or before signing), the SAS `sp` check (including no `sp` and an unreadable `sp`), and the ADLS and S3 URL composition (with a key holding a space, `#`, and non-ASCII, encoded exactly once) in `crates/lakehouse-engine/src/scan/file_list_tests.rs`; `GenericFormat::of_catalog` in `crates/lakehouse-engine/src/adapter/table_identity_tests.rs`.

The E2E tests fetch `FILE_URL` with a Python scalar UDF (`urllib`) from the Docker image's default container; the Rust recipe is checked manually. The URL host is the storage endpoint the scan uses, which the Exasol container already reaches.

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| Lakekeeper File Tables | `make lakekeeper-up`, upload a 3 MB PDF under a prefix, register a generic table of format `pdf` at that prefix, `CREATE VIRTUAL SCHEMA ... CATALOG_KIND = 'LAKEKEEPER'`, then `SELECT FILE_PATH, FILE_SIZE, CONTENT_TYPE, FILE_URL FROM <vs>.<table>` and `curl -o /tmp/f.pdf '<FILE_URL>'` from the host | One row; `curl` writes a file whose SHA-256 equals the uploaded file's |
| Lakekeeper File Tables (recipe) | Build and install the Rust scalar UDF from `docs/file-tables.md`, then `SELECT FILE_PATH, <udf>(FILE_URL) FROM <vs>.<table>` | One row per file whose byte count and SHA-256 equal the uploaded file's |
| Lakekeeper File Tables (ADLS) | The Azure suite's vended warehouse, a `pdf` generic table read by a `select`-only principal, then `curl` of its `FILE_URL`; then the same table under the operator principal | The file's bytes; under the operator, the table in `SKIPPED_TABLES` with the read-only-principal reason |
| Lakekeeper Generic Tables | `ALTER VIRTUAL SCHEMA <vs> REFRESH` over a namespace holding a `lance` generic table | The `lance` table is listed with the five file-table columns and absent from `SKIPPED_TABLES` |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace --lib` | 0 failures |
| E2E local | `make e2e-up test-e2e` | 0 failures |
| E2E Lakekeeper | `make lakekeeper-up test-e2e-lakekeeper` | 0 failures |
| E2E Azure | `make test-e2e-azure` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
