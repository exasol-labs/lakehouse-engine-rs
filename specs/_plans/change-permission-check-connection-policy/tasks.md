# Tasks: change-permission-check-connection-policy

- [x] 1. Shared did-you-mean helper: move `suggestion`, `nearest_name`, `edit_distance` out of `adapter/properties.rs` into a crate-level module with its tests (vs-properties/property-name-validation)
- [x] 2. `connection.rs`: closed CONNECTION field-name list and the unknown-field check, with did-you-mean and no values (connection/connection-credentials: unknown field, every field known)
- [x] 3. `connection.rs`: read `permission_check` and `user_mapping` as strings, refusing a non-string value (vs-adapter/lakekeeper-permission-check: invalid permission fields)
- [x] 4. `adapter/permission.rs`: settings parsed from the CONNECTION fields, errors name the CONNECTION and the field names (vs-adapter/lakekeeper-permission-check)
- [x] 5. `adapter/connection.rs` and `adapter/mod.rs`: read the policy with the CONNECTION, keep it in the statement state, map the user before role assumption (vs-adapter/lakekeeper-permission-check, catalog/pushdown-catalog-session)
- [x] 6. `adapter/properties.rs`: remove the two permission properties (Dead Code Removal, vs-properties/property-name-validation)
- [x] 7. Export: the field-name check and the refusal of a non-empty `permission_check` (export/export-catalog-storage, connection/connection-credentials)
- [x] 8. E2E: payload `extra_fields` in the test password, local-suite rows in the export refusal and CONNECTION rotation tests, property-validation examples (connection/connection-credentials, export/export-catalog-storage, vs-properties/property-name-validation)
- [x] 9. E2E Lakekeeper: policy in the CONNECTION payload, the alter-only user in the list-and-refresh test, the unmappable user before role assumption (vs-adapter/lakekeeper-permission-check)
- [x] 10. Docs, mission, comments, fixture README, Cargo.toml comment: no trace of the removed properties (Dead Code Removal, Requirements)
- [x] 11. Measure the longest CONNECTION password on the Docker Exasol against a 5,000-entry lookup template (intent D7)
- [x] 12. Verification checklist: build, host tests, local E2E, Lakekeeper E2E, lint and format, no-trace and no-narration greps
