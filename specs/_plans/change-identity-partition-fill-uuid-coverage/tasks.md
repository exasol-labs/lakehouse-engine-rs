# Tasks: change-identity-partition-fill-uuid-coverage

- [x] 1. Extend `IDENT_PART_BYTES_TEXT` with the `uuid` row and assert `U` in `reconstructed_identity_values_equal_stored_values_for_every_type` (RED: no `U` column)
- [x] 2. Add the `u uuid` identity column to `seed_ident_part_bytes` and fix its doc comment (GREEN, Dead Code Removal)
- [x] 3. `specs/testing.md` § Spark fixtures: new positional-delete reason
- [x] 4. `docker-compose.yml` `spark-iceberg-fixtures` comment
- [x] 5. `run_fixtures.sh` and `create_tpch_deletes.sql` headers
- [x] 6. `make_deletes_remote.py` docstring
- [x] 7. `git grep` check returns only the ADR fragment and recorded plans
