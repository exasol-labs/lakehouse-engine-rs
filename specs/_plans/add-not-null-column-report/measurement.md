# Measurement: add-not-null-column-report (plan Task 1)

Exasol 2025.1.16 (local Docker stack), `.so` built from this branch with `isNullable: false` on non-nullable, unrefused notes. Iceberg table `nn_t` with required `id` and optional `score`, and `keys_t` whose keys 4 and 5 match no `id`.

## Exasol 2025.1.16

| Check | Result |
|-------|--------|
| `createVirtualSchema`, `REFRESH`, `SET` accept `isNullable` | Yes |
| `COLUMN_IS_NULLABLE` | `ID` `FALSE`, `SCORE` `TRUE` after all three |
| `WHERE ID IS NOT NULL` | Pushed as written: filter `("ID" IS NOT NULL)` |
| `WHERE ID IS NULL` | Reaches the adapter. The adapter's Iceberg file pruning drops every file on the required field and answers `... FROM DUAL WHERE 1=0`. Not an Exasol rewrite |
| `COUNT(ID)` | Pushed as `countcol ID`, not rewritten to `COUNT(*)` |
| `COUNT(ID), COUNT(*)` | `countcol ID` and `count`: kept separate |
| `ID IS NOT NULL AND SCORE > 0` | Filter keeps `ID IS NOT NULL` |
| `ID IS NULL OR SCORE = 10` | Filter keeps `ID IS NULL` |
| `COALESCE(ID, 0)` | Projection keeps `CASE WHEN ID IS NOT NULL ...` |
| `CASE WHEN ID IS NULL THEN 0 ELSE 1 END` | Projection keeps `ID IS NULL` |
| `COUNT(r.ID)` over `keys_t LEFT JOIN nn_t` | Broadcast left outer join, `countcol` on `LHS_T1.ID`; returns 2, matches native |
| `WHERE r.ID IS NULL` over the same join | Filter `("LHS_T1"."ID" IS NULL)` pushed; returns 4, 5, matches native |
| `iceberg_column_made_optional_after_refresh_fails_until_refresh` | Passes unchanged: `WHERE QTY IS NULL` still reaches the adapter and fails with the refresh error |

Exasol 2025.1.16 shows no rewrite from the NOT NULL declaration in any pushdown measured. D6 applies: the plan stops for the user's decision.

## Exasol 8.29.13

Not measured: D6 already applies on 2025.1.16, because the criterion needs a rewrite both versions show.
