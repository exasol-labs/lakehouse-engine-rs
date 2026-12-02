# Tasks: change-iceberg-unknown-column-read

- [x] 1. Unit test: top-level `unknown` not refused (declares `utf8`, nullable); nested `unknown` refused naming member path (plan Task 2)
- [x] 2. `iceberg.rs`: stop refusing a top-level `unknown`, keep nested refusal; fix `declaration` doc (plan Task 1, Dead Code Removal)
- [x] 3. E2E seed helpers `seed_unknown_promotion_before` / `seed_unknown_promotion_after` (plan Task 3)
- [x] 4. E2E `e2e_unknown_column_reads_null_and_promotes` (plan Task 4, Scenario Coverage)
- [x] 5. `docs/catalogs.md` (plan Task 5)
- [x] 6. Stale "unreachable `unknown`" comments in `crates/` (plan Task 6)
