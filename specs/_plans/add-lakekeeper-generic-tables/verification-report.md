# Verification Report: add-lakekeeper-generic-tables

## Verdict

| Result | Details |
|--------|---------|
| **PASS, with one local environmental failure** | Every scenario has a passing test. The Lakekeeper (75/75) and Unity (54/54) suites pass. The local suite passes 483 of 484; `test_many_partitions_export_completes` fails on this host with its UDF process killed (signal 9), in export code this plan does not change, and it passes on main's CI |
| Code review | 7 findings, 7 fixed |

| Check | Status |
|-------|--------|
| Build | ✓ |
| Tests | ✓ unit, Lakekeeper, Unity; ✗ one local export test (environmental, see Notes) |
| Lint | ✓ |
| Format | ✓ |
| Scenario Coverage | ✓ |
| Manual Tests | ✓ through the E2E tests that run the same commands (see Manual Tests) |

## Test Evidence

### Coverage

| Type | Coverage % |
|------|------------|
| Unit | not measured |
| Integration | not measured |

### Test Results

All runs are against Lakekeeper v0.15.3 (main's #759, merged into the branch before the runs) and the `.so` built from the final source.

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit | `cargo test --workspace --lib` | 2176 / 2176 | 0 |
| Integration (Lakekeeper) | `cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test` | 75 / 75 | 0 |
| Integration (Unity, regression) | `cargo test --workspace --features lakehouse-e2e/unity-e2e --test e2e_unity_test` | 54 / 54 | 0 |
| Integration (local) | `cargo test --workspace --features lakehouse-e2e/exasol-e2e --test e2e_local` | 483 / 484 | 0 |

### Manual Tests

`exapump` is not installed on this host. Each manual check in the plan runs as the E2E test below, which issues the same SQL and catalog calls against the live stack.

| Test | Result |
|------|--------|
| Register a Delta generic table, `CREATE VIRTUAL SCHEMA ... CATALOG_KIND='LAKEKEEPER'`, `SELECT COUNT(*)`, generic note (`generic_tables_are_listed_with_columns_from_their_files`, `lakekeeper_kind_lists_iceberg_and_generic_tables`) | ✓ |
| Permission-checked query refused for a principal without a grant, naming the table and principal (`permission_check_covers_generic_tables`) | ✓ |
| `doc` reported as `TABLE_COMMENT` (`generic_tables_report_doc_as_comment`) | ✓ |
| Misspelled `CATALOG_KIND` lists `LAKEKEEPER` among the accepted values (`misspelled_required_property_reports_the_misspelling`) | ✓ |
| `lance` generic table in `SKIPPED_TABLES` with the format reason (`unreadable_generic_tables_are_skipped_with_reasons`) | ✓ |
| Deletion-vector fixture returns the current version's rows (`delta_generic_table_matches_native_rows_under_every_shape`) | ✓ |

## Tool Evidence

### Linter

```
make lint → exit 0 (cargo clippy --workspace --all-targets, -D warnings)
```

### Formatter

```
make fmt-check → exit 0
```

## Scenario Coverage

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| vs-adapter | catalog-kind-selection | The Iceberg REST kind sends no generic-table request | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `iceberg_rest_kind_lists_iceberg_tables_only` | Pass |
| vs-adapter | catalog-kind-selection | CATALOG_KIND naming Lakekeeper resolves the Lakekeeper kind | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `lakekeeper_kind_lists_iceberg_and_generic_tables` | Pass |
| vs-adapter | catalog-kind-selection | An unrecognized CATALOG_KIND value is rejected with a clear error | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `misspelled_required_property_reports_the_misspelling` | Pass |
| vs-adapter | lakekeeper-permission-check | The check is accepted only for an Iceberg REST catalog URI that ends in /catalog | `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs`, `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | wrong-kind test with the new text; `permission_check_covers_generic_tables` | Pass |
| vs-properties | create-virtual-schema-adapter-notes | Schema-level adapterNotes hold only the skipped tables and the catalog prefix; The Iceberg REST catalog prefix is recorded at schema level | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `lakekeeper_kind_lists_iceberg_and_generic_tables` | Pass |
| vs-adapter | lakekeeper-generic-tables | Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_are_listed_with_columns_from_their_files` | Pass |
| vs-adapter | lakekeeper-generic-tables | A generic table the adapter cannot read is skipped with its reason | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `unreadable_generic_tables_are_skipped_with_reasons` | Pass |
| vs-adapter | lakekeeper-generic-tables | A catalog without the generic-table API fails the request | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs`, `crates/lakehouse-catalog/src/lakekeeper_tests.rs` | `lakekeeper_kind_needs_a_catalog_uri_ending_in_catalog`, `a_failed_generic_listing_names_the_url_and_the_api_without_the_token`, `generic_listing_needs_a_prefix` | Pass |
| vs-adapter | lakekeeper-generic-tables | A generic table that disappears is skipped and any other failure to read it fails the request | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs`, `crates/lakehouse-engine/src/adapter/lakekeeper_generic_tests.rs`, `crates/lakehouse-engine/src/adapter/pushdown/format/delta_table_tests.rs` | `generic_table_create_failures_fail_the_request`, `unreadable_formats_are_skipped_without_a_load` (the 404 skip), `a_checkpoint_the_store_refuses_fails_the_declaration` | Pass |
| vs-adapter | lakekeeper-generic-tables | A Delta generic table returns the rows of its current version under every pushdown shape | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `delta_generic_table_matches_native_rows_under_every_shape` | Pass |
| vs-adapter | lakekeeper-generic-tables | A Parquet generic table returns its directory's rows with partition values | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `parquet_generic_table_matches_native_rows` | Pass |
| vs-adapter | lakekeeper-generic-tables | A generic table is read only with the credential Lakekeeper vends for it | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_read_only_with_vended_credentials` | Pass |
| vs-adapter | lakekeeper-generic-tables | A generic note the virtual schema cannot plan is refused with a refresh hint | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs`, `crates/lakehouse-engine/src/adapter/pushdown/scan_resolution_tests.rs` | `stale_generic_note_is_refused_with_refresh_hint` (dropped and reformatted tables); the refusal under other kinds: unit test in `scan_resolution_tests.rs` | Pass |
| vs-adapter | lakekeeper-generic-tables | A scoped refresh loads only the requested generic tables | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `scoped_refresh_loads_only_the_requested_generic_table` | Pass |
| vs-adapter | catalog-comments | A Lakekeeper generic table reports its doc as its comment | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_report_doc_as_comment` | Pass |
| vs-adapter | lakekeeper-permission-check | One batch-check per pushdown decides every table that no earlier pushdown of the statement checked | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `permission_check_covers_generic_tables` | Pass |
| vs-adapter | catalog-kind-selection | A Unity Catalog or Glue table is planned by the format its catalog reports | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `delta_generic_table_matches_native_rows_under_every_shape`, `parquet_generic_table_matches_native_rows` | Pass |
| direct-storage | direct-storage-properties | An unparseable MERGE_SCHEMA or HIVE_PARTITIONING value is rejected, never defaulted | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `merge_schema_is_checked_under_the_lakekeeper_kind` | Pass |
| vs-properties | create-virtual-schema-adapter-notes | Every skipped table is recorded with its reason under every catalog kind | `crates/lakehouse-engine/src/adapter/adapter_tests.rs` | `skipped_tables_are_recorded_with_reasons_for_every_kind` | Pass |
| file-planning | pushdown-planning-file-resolution | Pushdown derives the scanned Iceberg table from the involved virtual table | `crates/lakehouse-engine/src/adapter/table_identity_tests.rs` | `generic_member_is_read_and_malformed_values_are_refused` | Pass |
| delta | delta-table-planning | Delta Table Planning Background | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `delta_generic_table_matches_native_rows_under_every_shape` | Pass |

## Notes

- `test_many_partitions_export_completes` fails locally in both full runs. Exasol logs `exaudfclient terminated with signal 9`, and the test then loses its WebSocket. The test builds a 560,000-row, 40-column export into 1,000 partitions on a host that also runs a second Exasol stack. The plan changes no file under `crates/lakehouse-engine/src/export`, `crates/lakehouse-engine/src/scan`, or `crates/lakehouse-catalog-write`, and main's CI passes the test. CI on this PR is the decisive run.
- The refusal of a generic note after `CATALOG_KIND` changes away from `LAKEKEEPER` is tested by unit only. Through SQL the state is unreachable: `ALTER VIRTUAL SCHEMA ... SET` lists the source again and replaces every table note.
- Lakekeeper v0.15.3 refuses a mixed-case `format` at registration, so case-insensitive format admission is tested by unit only (`a_catalog_format_is_admitted_without_regard_to_case`).
- The review's checkpoint finding was a real defect: a checkpoint read that the store refused arrived as `Arrow error: External: ...` and was classified as a kernel refusal, so CREATE skipped the table. `is_storage_failure` now walks the error's source chain.
- Host-only workarounds, not committed: compose under Podman rejects `healthcheck.start_interval` (a local override resets it), Exasol's resolver was pointed at the Podman network DNS, `EXASOL_CONTAINER` names the container because Podman's `ps` lacks the `publish` filter, and Unity listens on port 38080 because another stack holds 18080.
