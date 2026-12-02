# Intent: add-not-null-column-report

## Interview

- Q: Exasol folds `c IS NULL` on a stale NOT NULL column without calling the adapter? → A: Measure first; if it folds, document in `semantic-differences.md` and narrow the two stale-check scenarios
- Q: Where is the Delta side proven? → A: Unit test plus a Unity E2E assertion on `EXA_ALL_COLUMNS`
- Q: Which Exasol optimization does the E2E pin? → A: Whatever Exasol 8 and 2025 both apply, at least one

## Directions

- [D1] NOT NULL is decided from the column's note alone: `nullable` false and no `refused` member; an unreadable note reports nullable. One owner of the note format, and the catalog crate's encoded slot stays a string.
- [D2] Formats that stay nullable (Unity Parquet, Glue Hive Parquet, direct storage) get no format branch, because their notes already declare every column nullable.
- [D3] A nullable column omits `isNullable` instead of sending `true`, matching the established adapters and leaving Exasol's default.
- [D4] The relaxed-column acceptance criterion reuses the existing E2E `iceberg_column_made_optional_after_refresh_fails_until_refresh`, which already runs `WHERE QTY IS NULL` after the relaxation; it becomes the fold measurement.
- [D5] If Exasol rejects `isNullable` on 8.x or 2025.x, the plan stops and asks the user, because the criterion requires both versions.
- [D6] If Task 1 finds no rewrite that both Exasol 8 and 2025 show in `EXPLAIN VIRTUAL`, the plan stops and asks the user, because the acceptance criterion needs one visible optimization.
- [D7] Task 1 also checks a left outer join whose NOT NULL side has unmatched rows, because a `COUNT(r.id)` or `r.id IS NULL` rewrite there could return wrong rows with no stale source; a mismatch stops the plan and goes to the user.
- [D8] Task 1 found no Exasol rewrite on 2025.1.16. The user chose to drop the rewrite step from the parity scenario, keep the row parity and the left-join cases, and skip Task 6 because no fold happens.
