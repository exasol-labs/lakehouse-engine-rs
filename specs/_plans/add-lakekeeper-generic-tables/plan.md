# Plan: add-lakekeeper-generic-tables

## Summary

A virtual schema over a Lakekeeper catalog with `GENERIC_TABLES = 'TRUE'` exposes the namespace's Delta and Parquet generic tables beside its Iceberg tables, reading their columns and rows from their files with the credentials Lakekeeper vends. The Lakekeeper permission check covers them through `generic-table` operations.

## Context

- Lakekeeper's Generic Table API (Lakekeeper 0.12 and later; the E2E stack runs `quay.io/lakekeeper/catalog:v0.13.1`) catalogs non-Iceberg tables in an Iceberg warehouse: name, opaque `format` string, `base-location`, free-form `doc`, and an informational `schema` that Lakekeeper validates against no data file (https://docs.lakekeeper.io/docs/latest/generic-tables/, `docs/docs/api/generic-table-open-api.yaml` at v0.13.1).
- Endpoints: `GET /lakekeeper/v1/{prefix}/namespaces/{namespace}/generic-tables` (`identifiers`, `next-page-token`), `GET .../generic-tables/{table}` (`table`, `config`, `storage-credentials` when `X-Iceberg-Access-Delegation` is sent), `GET .../generic-tables/{table}/credentials`. Generic and Iceberg tables share one identifier space per namespace.
- Lakekeeper authorizes a generic-table load with `get_metadata` and its credentials with `read_data`, and its `/management/v1/action/batch-check` accepts a `generic-table` operation beside `table` (`crates/lakekeeper/src/api/management/v1/check.rs` at v0.13.1).
- The engine already reads Delta logs (`DeltaTable`, Unity Catalog kind) and Parquet directories (`ParquetDirectoryTable`, direct-storage kind). `DeltaTable::open` takes `UnityTableStorage`, so it is bound to the Unity session today.
- `lakehouse-catalog` declares no Delta, Arrow, or Parquet dependency (`specs/architecture.md` § Constraints), so reading a generic table's columns belongs in the engine, as the direct-storage client does.
- Governing format specs. Delta protocol, "Column Mapping": "The column mapping is governed by the table property `delta.columnMapping.mode` being one of `none`, `id`, and `name`. The table property should only be honored if the table's protocol has reader and writer versions and/or table features that support the `columnMapping` table feature."; the plan reuses the Unity `type_json` declaration path, which implements this, unchanged. Delta protocol, "Change Metadata": `schemaString` is "Schema of the table" and `partitionColumns` "an array containing the names of columns by which the data should be partitioned"; CREATE reads both from the current snapshot. No deviation: the reader-feature gate (`delta/delta-reader-feature-gating`) still refuses unsupported reader features at pushdown. Parquet generic tables have no table protocol; they follow the direct-storage seam, including its Hive partition rule.
- Architecture changes: `architecture.md` in this plan directory (vs-adapter, format-readers, table-identity, lakehouse-catalog, the identifier note interface, the property set, and the Generic Table API dependency).

## Features

| Feature | Status | Spec |
|---------|--------|------|
| vs-adapter/lakekeeper-generic-tables | NEW | `vs-adapter/lakekeeper-generic-tables/spec.md` |
| vs-adapter/lakekeeper-permission-check | CHANGED | `vs-adapter/lakekeeper-permission-check/spec.md` |
| vs-adapter/catalog-comments | CHANGED | `vs-adapter/catalog-comments/spec.md` |
| vs-properties/property-name-validation | CHANGED | `vs-properties/property-name-validation/spec.md` |
| vs-properties/property-value-validation | CHANGED | `vs-properties/property-value-validation/spec.md` |
| vs-adapter/catalog-kind-selection | CHANGED | `vs-adapter/catalog-kind-selection/spec.md` |
| direct-storage/direct-storage-properties | CHANGED | `direct-storage/direct-storage-properties/spec.md` |
| vs-properties/create-virtual-schema-adapter-notes | CHANGED | `vs-properties/create-virtual-schema-adapter-notes/spec.md` |
| delta/delta-table-planning | CHANGED | `delta/delta-table-planning/spec.md` |

## Impact

- New virtual schema property `GENERIC_TABLES` (`TRUE` or `FALSE`, default `FALSE`), valid only under the Iceberg REST kind. With it on, a Lakekeeper virtual schema lists Delta and Parquet generic tables, skips other formats in `SKIPPED_TABLES`, and skips every generic table when the CONNECTION does not set `use_vended_credentials`.
- With it on, CREATE, REFRESH, and SET PROPERTIES read each generic table's Delta log or Parquet footers, and fail when the catalog does not serve the generic-table API.
- A generic table's identifier note carries `"generic": "delta"` or `"parquet"`. Iceberg table notes are unchanged.
- With it on, the catalog URI must end in `/catalog`, because the generic-table API base is derived from it.
- `MERGE_SCHEMA` and `HIVE_PARTITIONING` now affect Parquet generic tables under the Iceberg REST kind, and an unparseable value is rejected there when `GENERIC_TABLES` is `TRUE`. Otherwise they still have no effect there.
- With `permission_check = LAKEKEEPER`, a generic table is checked with a `generic-table` `read_data` operation.
- Docs: `docs/tuning.md` (`GENERIC_TABLES`), `docs/catalogs.md` (Lakekeeper section: generic tables, the vending requirement, the `select` grant the CONNECTION's identity needs on generic tables to receive vended credentials, the `/catalog` URI rule, `SKIPPED_TABLES` reasons, comments).
- Breaking changes: none. Without the property every request is byte-identical to today.

## Requirements

| Requirement | Details |
|-------------|---------|
| Lakekeeper client | Engine-side `LakekeeperCatalogClient` in `crates/lakehouse-engine/src/adapter/lakekeeper_generic.rs` wraps `IcebergRestCatalogClient`, implements `CatalogClient` and `ScanCatalog`, and is built by the one catalog-kind match when `GENERIC_TABLES` is `TRUE` |
| Catalog crate | `lakehouse-catalog/src/lakekeeper.rs` gains `list_generic_tables` (paginated) and `load_generic_table` (with the delegation header) as free functions over `CatalogSession`, through the shared catalog HTTP client, with redacted errors |
| Delta storage seam | `DeltaTable::open` takes a storage source that Unity (`UnityTableStorage`) and the Lakekeeper client both provide: table root, effective `StorageBackend`, store, and, for Unity only, the catalog-managed commit lookup and property distinct counts |
| Delta declaration | CREATE opens the current Delta snapshot and builds a neutral `CatalogTable` whose columns carry each log `StructField` as `ColumnSourceType::Unity { type_json }`, `properties` the log's `configuration`, and `partition_columns` the log's `partitionColumns`, so `catalog_declaration::declare` handles it unchanged |
| Identifier note | `table_identity` encodes and reads the `generic` member; `read_identifier` returns the name with the optional generic format |
| Scan load interface | `ScanCatalog::load_for_scan` and `ScanCatalog::authorize` take each table identifier with its note's optional generic format instead of a bare `&str`; the plain `IcebergRestCatalogClient` refuses a generic identifier with the refresh hint, and the Lakekeeper client routes it to the generic-table load |
| Generic API base | The Lakekeeper generic-table base URL shares the `/catalog` suffix rule of `lakekeeper_management_url` in one function; the permission check's error text for a URI without `/catalog` stays unchanged |
| No regression | With `GENERIC_TABLES` absent or `FALSE`, the catalog-kind match builds the same clients as today, and every request, response, batch-check body, and pushdown SQL stays byte-identical. The `DeltaTable::open` storage seam keeps the Unity catalog-managed commit lookup and property distinct counts unchanged, and the `ScanCatalog` signature change passes no generic format for the Unity, Glue, and direct-storage kinds |
| Permission check | `lakekeeper_batch_check` takes each identifier with its kind and emits a `generic-table` operation for generic tables |

## Dependencies

- Lakekeeper 0.12 or later with an STS-capable storage profile (local stack: SeaweedFS with `sts-enabled: true`, already provisioned by `crates/lakehouse-e2e/tests/common/lakekeeper.rs`).

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| None | n/a | The change adds a path; `UnityTableStorage` stays as the Unity storage source of `DeltaTable::open` |

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| Without GENERIC_TABLES the Iceberg REST kind sends no generic-table request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_off_lists_iceberg_tables_only` |
| Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_are_listed_with_columns_from_their_files` |
| A generic table the adapter cannot read is skipped with its reason | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `unreadable_generic_tables_are_skipped_with_reasons` |
| A catalog without the generic-table API fails the request | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `generic_tables_need_a_lakekeeper_catalog_uri` (URI without `/catalog`, the local REST fixture); non-2xx listing and absent prefix: Unit, `crates/lakehouse-catalog/src/lakekeeper_tests.rs`, `generic_listing_refusal_names_url_and_status` and `generic_listing_needs_a_prefix` against `spawn_server` |
| A generic table that disappears is skipped and any other failure to read it fails the request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_table_create_failures_fail_the_request` (a load the proxy filter answers 403, a Delta location without `_delta_log`); the 404 skip: Unit, `crates/lakehouse-engine/src/adapter/lakekeeper_generic_tests.rs`, `generic_table_whose_load_answers_404_is_skipped` against `spawn_server` |
| A Delta generic table returns the rows of its current version under every pushdown shape | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `delta_generic_table_matches_native_rows_under_every_shape` |
| A Parquet generic table returns its directory's rows with partition values | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `parquet_generic_table_matches_native_rows` |
| A generic table is read only with the credential Lakekeeper vends for it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_read_only_with_vended_credentials` |
| A generic note the virtual schema cannot plan is refused with a refresh hint | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `stale_generic_note_is_refused_with_refresh_hint` |
| A scoped refresh loads only the requested generic tables | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `scoped_refresh_loads_only_the_requested_generic_table` |
| A Lakekeeper generic table reports its doc as its comment | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `generic_tables_report_doc_as_comment` |
| One batch-check per pushdown decides every table that no earlier pushdown of the statement checked (CHANGED) | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `permission_check_covers_generic_tables` |
| Every property the adapter reads is known under every catalog kind (CHANGED) | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `create_accepts_every_known_property_name` (extended with `GENERIC_TABLES`) |
| An invalid tuning value fails the statement and names the accepted values (CHANGED) | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `create_rejects_each_invalid_tuning_value` (extended with `GENERIC_TABLES = 'YES'`) |
| Absent CATALOG_KIND resolves the Iceberg REST catalog kind (CHANGED) | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `delta_generic_table_matches_native_rows_under_every_shape` (asserts no Iceberg `loadTable` for the generic table) |
| A Unity Catalog or Glue table is planned by the format its catalog reports (CHANGED) | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `delta_generic_table_matches_native_rows_under_every_shape`, `parquet_generic_table_matches_native_rows` |
| An unparseable MERGE_SCHEMA or HIVE_PARTITIONING value is rejected, never defaulted (CHANGED) | Integration | `crates/lakehouse-e2e/tests/e2e_local/property_validation.rs` | `merge_schema_is_checked_under_iceberg_rest_only_with_generic_tables` |
| Every skipped table is recorded with its reason under every catalog kind (CHANGED) | Unit | `crates/lakehouse-engine/src/adapter/adapter_tests.rs` | `skipped_tables_are_recorded_with_reasons_for_every_kind` (extended with the generic reasons); live reasons in `unreadable_generic_tables_are_skipped_with_reasons` |
| Delta Table Planning Background (CHANGED) | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` | `delta_generic_table_matches_native_rows_under_every_shape` |

- Fixtures: a new `crates/lakehouse-e2e/tests/common/lakekeeper_generic.rs` copies the vendored delta-kernel fixtures `table-with-dv-small`, `basic_partitioned`, and `cdf-column-mapping-name-mode` (never mutated, per `specs/testing.md` § Fixtures) to their own base path in the Lakekeeper warehouse bucket, writes the Parquet directories through `raw_parquet.rs`, and registers each through `POST .../generic-tables` with its `base-location`, idempotently. Each test has its own namespace and virtual schema. The native oracle tables load the same rows.
- `generic_tables_on_a_catalog_without_the_api_fails` runs against the local stack's plain Iceberg REST catalog, which serves no `/lakekeeper/v1/` path.
- Unit tests (sibling `_tests.rs` files): the generic-table list and load answer parsing and pagination in `lakehouse-catalog/src/lakekeeper_tests.rs`, the `generic-table` batch-check body in the same file, the note encode and read round trip in `adapter/table_identity_tests.rs`, and the format admission (case, skip reasons) in `adapter/lakekeeper_generic_tests.rs`.
- `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs` declares the new `generic_tables` module.
- Regression guards: the existing Unity Catalog suite covers the `DeltaTable::open` refactor (catalog-managed tables, deletion vectors, column mapping), the existing Lakekeeper permission-check tests cover the unchanged `table` batch-check body, and the local suite covers Iceberg REST and direct storage under the new `ScanCatalog` signature. The Glue and Azure suites need cloud accounts. Their kinds change only in that signature, which the unit tests of `adapter/pushdown/scan_catalog_tests.rs` cover.

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| vs-adapter/lakekeeper-generic-tables | `make cross-udf-build lakekeeper-up`, register a Delta table with `curl -X POST .../lakekeeper/v1/<prefix>/namespaces/<ns>/generic-tables -d '{"name":"gt_delta","format":"delta","base-location":"s3://<bucket>/gt_delta"}'`, then `CREATE VIRTUAL SCHEMA vs_gt USING lhvs.lakehouse_adapter WITH CATALOG_CONNECTION='LK_VENDED' NAMESPACE='<ns>' GENERIC_TABLES='TRUE'` and `SELECT COUNT(*) FROM vs_gt.GT_DELTA` via exapump | `GT_DELTA` listed in `EXA_ALL_VIRTUAL_TABLES` with note `{"name":"<ns>.gt_delta","generic":"delta"}`; the count equals the fixture's row count |
| vs-adapter/lakekeeper-permission-check | Same schema through a CONNECTION with `permission_check = LAKEKEEPER`; query as a user whose principal holds no grant on `gt_delta` | Query refused, the error names `<ns>.gt_delta` and the principal |
| vs-adapter/catalog-comments | Register the table with `"doc":"orders"`; `SELECT TABLE_COMMENT FROM EXA_ALL_TABLES WHERE TABLE_NAME='GT_DELTA'` on Exasol 2025 | `orders` |
| vs-properties/property-name-validation, property-value-validation | `ALTER VIRTUAL SCHEMA vs_gt SET GENERIC_TABLES='YES'` | Error `invalid value 'YES' for 'GENERIC_TABLES': expected TRUE or FALSE` |
| vs-properties/create-virtual-schema-adapter-notes | Register a `lance` generic table, `ALTER VIRTUAL SCHEMA vs_gt REFRESH`, read `ADAPTER_NOTES` from `EXA_ALL_VIRTUAL_SCHEMAS` | `SKIPPED_TABLES` holds the `lance` table with `generic table format 'lance' is not readable; readable formats are delta and parquet` |
| delta/delta-table-planning | `SELECT * FROM vs_gt.GT_DELTA` over the deletion-vector fixture | Rows of the current version, deleted rows absent |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace --lib` | 0 failures |
| Test (E2E) | `make e2e-up test-e2e` | 0 failures |
| Test (Lakekeeper E2E) | `make lakekeeper-up test-e2e-lakekeeper` | 0 failures |
| Test (Unity E2E, regression) | `make unity-up test-e2e-unity` | 0 failures |
| Lint | `make lint` | 0 errors/warnings |
| Format | `make fmt-check` | No changes |
