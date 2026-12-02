# Intent: change-iceberg-unknown-column-read

## Interview

- Q: Before REFRESH, a promoted-to-`int` column still declared VARCHAR → A: clean type-mismatch error until REFRESH
- Q: Which `unknown` positions stop being refused → A: top-level only, nested stays refused
- Q: Lakekeeper coverage → A: local REST fixture only

## Directions

- [D1] A promotion to `string` reads its stored values before REFRESH too; the declared `VARCHAR` already admits a string file, so no extra code is needed or refused.
- [D2] The E2E fixture writes the pre-promotion file from an Arrow batch without the `unknown` columns, so the E2E proves the absent-field NULL fill the Iceberg spec names. iceberg-rust's own writer would store a Parquet null column (it maps `unknown` to Arrow `Null`), which only type-relaxation's physical-Null admission would prove. (User corrected.)
- [D3] One fixture table carries two `unknown` columns promoted together, one to `int` and one to `string`, so one seed and one REFRESH cover both acceptance cases.
- [D4] The pre-REFRESH clean error is pinned by one assertion in the same E2E test, because it is the behavior users hit between a source promotion and REFRESH.
