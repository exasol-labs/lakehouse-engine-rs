# Tasks: add-lakekeeper-generic-tables

- [x] 1. `CatalogKind::Lakekeeper` parses from `LAKEKEEPER` in any case; the unrecognized-kind error lists `LAKEKEEPER` (catalog-kind-selection)
- [x] 2. Every `IcebergRest` site treats `Lakekeeper` the same: required `NAMESPACE`, CONNECTION preconditions, `CATALOG_PREFIX` note; the Lakekeeper kind rejects a catalog URI without `/catalog` before any catalog request (catalog-kind-selection, adapter-notes)
- [x] 3. Permission check accepted under Iceberg REST and Lakekeeper, with the new wrong-kind error text (lakekeeper-permission-check)
- [x] 4. `lakehouse-catalog`: generic-table base URL sharing the `/catalog` rule; `list_generic_tables` (paginated, namespace encoding, non-2xx error naming URL, status, redacted body); `load_generic_table` (delegation header, 404 distinguished, redacted errors) (lakekeeper-generic-tables)
- [x] 5. Batch-check emits a `generic-table` operation for generic tables, `table` bodies unchanged (lakekeeper-permission-check)
- [x] 6. Identifier note: encode `generic`, read `generic`, refuse a malformed `generic` member (pushdown-planning-file-resolution)
- [x] 7. Scan load interface carries the optional generic format; pushdown refuses a generic note under every kind other than Lakekeeper (pushdown-planning-file-resolution, lakekeeper-generic-tables)
- [x] 8. `DeltaTable::open` takes a storage source; Unity behavior unchanged (delta-table-planning)
- [x] 9. Delta declaration from the current snapshot at CREATE: columns as `type_json`, configuration, partition columns (delta-table-planning, lakekeeper-generic-tables)
- [x] 10. `LakekeeperCatalogClient` listing: Iceberg plus generic tables, format admission and skip reasons, vending requirement, 404 skip, kernel-refused snapshot skip, other failures fail, `doc` comment, Parquet via the directory seam with `MERGE_SCHEMA` and `HIVE_PARTITIONING` (lakekeeper-generic-tables, catalog-comments, adapter-notes, direct-storage-properties)
- [x] 11. `LakekeeperCatalogClient` scan load: generic Delta and Parquet over vended storage, format-mismatch and dropped-table refusal with refresh hint, permission authorize with generic operations (lakekeeper-generic-tables)
- [x] 12. E2E: generic-table fixtures and the `generic_tables` module of the Lakekeeper suite; updated unrecognized-kind and wrong-kind permission tests; `MERGE_SCHEMA` under the Lakekeeper kind
- [x] 13. Docs: `docs/tuning.md`, `docs/catalogs.md`, `specs/mission.md` glossary and Core Capability 8
- [x] 14. Verification: checklist suites, scenario coverage audit, manual checks
