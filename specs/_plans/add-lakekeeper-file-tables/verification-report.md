# Verification Report: add-lakekeeper-file-tables

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | Every scenario has a passing test, except the two Azure scenarios: their tests compile but were not run, because no Azure credentials are available here. One local E2E test outside this change fails on an Exasol `LOWMEMORY` abort of the local container. |
| Code review | 3 findings — 3 fixed |

| Check | Status |
|-------|--------|
| Build | ✓ |
| Tests | ✓ (1 local E2E failure outside this change, see Notes) |
| Lint | ✓ |
| Format | ✓ |
| Scenario Coverage | ✓ (2 Azure scenarios not run) |
| Manual Tests | ✓ (ADLS manual test not run) |

## Test Evidence

### Coverage

| Type | Coverage % |
|------|------------|
| Unit | not measured |
| Integration | not measured |

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit (`cargo test --workspace --lib`) | 2218 | 2218 | 0 |
| Integration, Lakekeeper (`make test-e2e-lakekeeper`) | 102 | 102 | 0 |
| Integration, local (`make test-e2e`) | 496 | 495 | 0 |
| Integration, Azure (`make test-e2e-azure`) | 0 | 0 | 0 |

### Manual Tests

| Test | Result |
|------|--------|
| Lakekeeper File Tables: a `pdf` generic table with 2500000-byte `a.pdf` and four other files, `SELECT FILE_PATH, FILE_SIZE, CONTENT_TYPE, FILE_URL` and a fetch of each `FILE_URL` from a UDF on the cluster | ✓ one row per file, each fetch returns `FILE_SIZE` bytes. The host `curl` step was replaced by the in-cluster fetch: the URL names the in-network endpoint `seaweedfs:8333`, which the host cannot resolve, and SigV4 signs the host |
| Lakekeeper File Tables (recipe): the Rust UDF of `docs/file-tables.md` built in `rust:1.98.1-trixie`, uploaded to BucketFS, `SELECT FILE_PATH, FILE_SIZE, UDFS.FILE_SHA256(FILE_URL) FROM FT_ROWS.DOCS` | ✓ each SHA-256 equals the uploaded bytes' (`a.pdf` 08a2f2c4…, `empty.txt` e3b0c442…, `my scan#1 é.pdf` a65adb8f…, `scans/b.PNG` 84d89877…) |
| Lakekeeper File Tables (ADLS) | ✗ not run: no Azure credentials |
| Lakekeeper Generic Tables: a `lance` generic table after `CREATE VIRTUAL SCHEMA` | ✓ listed as `LANCE_T` with the five file-table columns, absent from `SKIPPED_TABLES` (`unreadable_generic_tables_are_skipped_with_reasons`) |

## Tool Evidence

### Linter

```
make fmt-check lint: exit 0, no warnings
```

### Formatter

```
make fmt-check: exit 0, no changes
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| catalog | lakekeeper-file-tables | A generic table of another format is listed as a file table | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_tables_are_listed_with_fixed_columns` | Pass |
| catalog | lakekeeper-file-tables | A file table returns one row per file with a URL that reads it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs`, `crates/lakehouse-engine/src/scan/file_list_tests.rs` | `file_table_rows_carry_urls_that_read_each_file`, `each_assigned_file_is_one_row_with_its_raw_path_and_a_url` | Pass |
| catalog | lakekeeper-file-tables | An S3 FILE_URL expires with its vended credential | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs`, `crates/lakehouse-engine/src/scan/file_list_tests.rs` | `s3_file_url_expires_with_vended_credential`, `an_s3_url_lives_until_the_vended_expiry_capped_and_defaulted` | Pass |
| catalog | lakekeeper-file-tables | An ADLS file table's URL carries the vended SAS | `crates/lakehouse-e2e/tests/e2e_azure_test.rs`, `crates/lakehouse-engine/src/scan/file_list_tests.rs` | `adls_file_url_reads_a_nested_file` (not run), `an_adls_url_is_the_blob_url_of_the_object_with_the_vended_sas` | Unit pass, E2E not run |
| catalog | lakekeeper-file-tables | An ADLS file table whose SAS permits writes is refused | `crates/lakehouse-e2e/tests/e2e_azure_test.rs`, `crates/lakehouse-engine/src/adapter/lakekeeper_generic_tests.rs` | `adls_file_table_with_writable_sas_is_refused` (not run), `an_adls_file_table_whose_sas_permits_more_than_read_and_list_is_skipped` | Unit pass, E2E not run |
| catalog | lakekeeper-file-tables | A filter on a file attribute drops files before the scan | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs`, `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `file_attribute_filters_drop_files_at_plan_time`, `opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind` | Pass |
| catalog | lakekeeper-file-tables | A file table answers every pushdown shape as a native copy does | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs`, `crates/lakehouse-engine/src/adapter/pushdown/joins/sql_builders_tests.rs` | `file_table_matches_native_copy_under_every_shape`, `no_broadcast_pair_includes_a_file_table_in_either_direction` | Pass |
| catalog | lakekeeper-file-tables | A file table is permission-checked as a generic table | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs`, `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` | `permission_check_covers_generic_tables`, `opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind` | Pass |
| catalog | lakekeeper-file-tables | FILE_URL and the pushdown SQL never expose a signing secret | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_url_and_pushdown_sql_hold_no_secret` | Pass |
| storage-access | scan-spec-credential-reference | No credential appears in the generated SQL for any query shape | `crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs` | `file_url_and_pushdown_sql_hold_no_secret` | Pass |
| direct-storage | parquet-directory-seam-file-listing | The file pattern selects the listing depth and the file-name rule | `crates/lakehouse-engine/src/adapter/parquet_directory_tests.rs` | pattern test, `any_file_pattern_keeps_empty_objects_and_drops_directory_markers` | Pass |
| catalog | lakekeeper-generic-tables | A generic table the adapter cannot read is skipped with its reason | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `unreadable_generic_tables_are_skipped_with_reasons` | Pass |
| catalog | lakekeeper-generic-tables | A generic table with a fault of its own is skipped and a failing catalog or storage fails the request | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `a_refused_generic_load_is_skipped_and_a_failing_storage_fails_the_request` | Pass |
| catalog | lakekeeper-generic-tables | A generic table is read only with the credential Lakekeeper vends for it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_read_only_with_vended_credentials` | Pass |
| catalog | lakekeeper-generic-tables | A generic note the virtual schema cannot plan is refused with a refresh hint | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `stale_generic_note_is_refused_with_refresh_hint` | Pass |

## Notes

- `make test-e2e`: `export_partition::test_many_partitions_export_completes` fails, also when run alone. The Exasol session log shows `ABORT EXECUTION - reason: LOWMEMORY` during the `LAKEHOUSE_EXPORT` statement, which exports about 600 MB of rows. The change touches no export code (`crates/lakehouse-engine/src/export/`, `crates/lakehouse-catalog-write/`), so the failure comes from the memory of the local Exasol container, not from this change. CI is the reference run.
- The Azure suite needs Azure credentials, which this machine lacks. `adls_file_url_reads_a_nested_file` and `adls_file_table_with_writable_sas_is_refused` compile under `azure-e2e` but were not run. They also assume that a principal with only `select` on the warehouse is vended an `sp=rl` SAS, which only the Azure run confirms.
- Plan deviations found by the E2E runs, fixed in the spec delta: Lakekeeper refuses a generic-table format with uppercase letters, so the listing scenario registers `files` instead of `Files`. The character columns are reported nullable, as `vs-adapter/column-nullability` requires for every character column.
- Implementation decisions: `FileListLeg` carries the table identifier, so the expired-credential error names the table. `TableIdentifier` gains `file_table`. A zero-length object without children costs one delimiter listing to tell a directory marker from an empty file. The pushdown now names the generic table in a storage error of any generic format, because a file table first reads storage at query time.
- The OPA row-filter policy gained a rule for the test's file table `opa_files`. The adapter does not apply a `LIKE` row filter, so the rule uses equality.
- `common::opa_fixture` was widened to `azure-e2e` with `common::lakekeeper_authz`, which depends on it.
- The local Podman stack needed runtime workarounds that change no repo file: a `docker` wrapper that drops `healthcheck.start_interval` and adds `--userns=keep-id` to the build, `EXASOL_CONTAINER` set explicitly, and Exasol's name server pointed at the Podman gateway.
