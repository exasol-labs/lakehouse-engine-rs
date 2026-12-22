# Tasks: add-export-lakekeeper-permission-check

- [x] 1. Observe on a live Exasol that the export hook and the writers of the generated SELECT report the same current user (intent D12)
- [x] 2. Shared policy reader: `permission.rs` owns the five permission fields, `PolicySource`, `PermissionSettings`, and `UserMapping`; the adapter keeps the catalog-kind rule, the gate, and the row filters
- [x] 3. `lakehouse-catalog`: one batch-check for one export target (`commit`, `create_table`, `create_namespace`), with recorded fixtures
- [x] 4. `lakehouse-catalog-write`: the first missing level of a namespace
- [x] 5. Export CONNECTION read: shared policy fields, `OPA_TRINO` refusal, `/catalog` URI, user mapping (removes the `CHECK_FIELD` refusal)
- [x] 6. Writer spec signature
- [x] 7. Lakekeeper question in the statement's first call and in each writer
- [x] 8. E2E `export_permission.rs`, the `AuthzFixture` helpers it needs, and the captured fixtures
- [x] 9. Local E2E: `export_and_virtual_schema_refuse_the_same_permission_fields`, `export_refuses_an_opa_connection_before_reading`, removal of the old cases
- [x] 10. Documentation: `docs/export.md`, `docs/security.md`, `docs/catalogs.md`, `specs/mission.md`, batch-check `README.md`
- [x] 11. Checklist: build, unit tests, affected E2E suites, lint and format, manual test
