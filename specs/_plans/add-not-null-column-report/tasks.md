# Tasks: add-not-null-column-report

- [x] 1. `declares_not_null(note)` in `column_notes.rs` with unit tests (required, optional, refused-required, unreadable) (plan Task 2)
- [x] 2. `build_listing_virtual_tables` sets `isNullable: false` from `declares_not_null`; unit test over every catalog kind in `catalog_client_tests.rs` (plan Task 3)
- [x] 3. Measure on live Exasol 2025.1.16 (8.29.13 runs the E2E suite in task 10): key accepted, `COLUMN_IS_NULLABLE`, `EXPLAIN VIRTUAL` rewrites, left-join parity, relaxed-column test outcome; record in `measurement.md` (plan Task 1, D5, D6, D7)
- [x] 4. Replace the parity scenario's rewrite step per D8 (plan Task 1)
- [x] 5. E2E `non_nullable_columns_are_declared_not_null` in `e2e_local/refresh.rs` (plan Task 4)
- [x] 6. E2E `not_null_column_queries_match_native_exasol` in `e2e_local/refresh.rs` (plan Task 4)
- [x] 7. E2E `unity_delta_non_nullable_column_is_declared_not_null` in `e2e_unity_test.rs` (plan Task 5)
- [x] 8. Not applicable: Task 1 measured no fold (D8) (plan Task 6)
- [x] 9. `docs/catalogs.md` REFRESH lists for Iceberg and Unity Delta (plan Task 7)
- [x] 10. Verification checklist: build, unit, E2E 2025 (8.29.13 in CI), Unity, lint, changed-line coverage (plan Verification)
