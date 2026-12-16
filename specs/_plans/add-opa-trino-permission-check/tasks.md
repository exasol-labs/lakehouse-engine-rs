# Tasks: add-opa-trino-permission-check

- [x] 1. `lakehouse-catalog/src/opa.rs`: address check, Trino input, answer reading, concurrent requests (opa-permission-check, catalog-http-resilience)
- [x] 2. `TableNotes` returns every column's source name (opa-permission-check: columns of the input)
- [x] 3. CONNECTION fields `opa_policy_uri` and `opa_trino_catalog` (connection-credentials)
- [x] 4. `permission.rs`: `OPA_TRINO` mode, one connection check, mapping and denial wording per mode; dead code removed (opa- and lakekeeper-permission-check)
- [x] 5. `pushdown/`: `for_request` and `ScanCatalog::authorize` take each table's columns (opa-permission-check, pushdown-format-neutral-resolution)
- [x] 6. Stack: policy rules for the denied catalog user and `opa.Denied_Mixed`, `opa-via-proxy` host
- [x] 7. E2E harness: mixed-case fixture table, grants of the OPA users, `OPA_TRINO` payload helper
- [x] 8. E2E Lakekeeper: `opa.rs` tests of plan § Scenario Coverage; `Case::policy_allows` removed
- [x] 9. E2E local: defect rows in `credential_exposure.rs`, `direct_storage.rs`, and `export.rs`
- [x] 10. Docs: `security.md`, `catalogs.md`, `export.md`, `index.md`, `developer_guide.md`, `specs/testing.md`, `specs/mission.md`
- [x] 11. Verification: checklist, scenario audit, manual tests
