# Tasks: add-join-ndv-statistics

- [x] 1. Check against the local stack that an adapter script with `%udf_debug_level debug` writes a `debug` line that reaches a `SCRIPT_OUTPUT_ADDRESS` listener during `EXPLAIN VIRTUAL` (plan § Dependencies)
- [x] 2. `LoadedTable` answers distinct counts of asked columns; a table whose source holds no statistics answers none (column-distinct-counts: "A table whose source holds no statistics answers no count")
- [x] 3. Iceberg tables answer from the loaded metadata `statistics` (column-distinct-counts: Iceberg scenarios; unit tests in `iceberg_tests.rs`)
- [x] 4. Unity Catalog Delta and Parquet tables answer from `spark.sql.statistics.colStats.<column>.distinctCount` (column-distinct-counts: "A Unity Catalog table answers from its table properties")
- [x] 5. Glue session column statistics call (glue-catalog-client: "Column statistics return the distinct count of each asked column"; unit test in `client_tests.rs`)
- [x] 6. Glue Hive tables answer through the Glue session, sending no call for no column (column-distinct-counts: "A Glue Hive table asks Glue for the asked columns")
- [x] 7. The pushdown context carries the debug level; the join planner asks every leg for its statistics columns concurrently and writes one debug line per leg (pushdown-planning-join-statistics: all scenarios)
- [x] 8. E2E fixture: `scripts/spark-fixtures/create_table_statistics_fixture.sql`, its `run_fixtures.sh` entry, and its harness ground truth
- [x] 9. E2E helper under `crates/lakehouse-e2e/tests/common/`: a script output listener and a debug-level adapter schema
- [x] 10. Local E2E tests in `crates/lakehouse-e2e/tests/e2e_local/join_statistics.rs`
- [x] 11. Unity E2E test `unity_join_logs_ndv_from_table_properties`
- [x] 12. Glue E2E tests `glue_hive_join_logs_ndv_from_glue_statistics` and `glue_hive_join_without_statistics_permission_fails`
- [x] 13. Docs and IAM: `docs/catalogs.md`, `docs/tuning.md`, `test.env.example`, `deploy/data-stack/main.tf`, `specs/testing.md`
- [x] 14. Verification checklist (plan § Verification)
