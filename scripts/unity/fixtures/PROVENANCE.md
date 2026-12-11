# Vendored Delta fixture provenance (spike #325)

These are prebuilt Delta Lake tables copied verbatim from the **delta-kernel-rs**
test-data set at tag **v0.26.0** (`kernel/tests/data/`), the same reader chosen
in spike #317. Apache-2.0 licensed. They are read fixtures — never mutated.

| Directory | Upstream fixture | What it exercises | Serves | Verified read over SeaweedFS |
|---|---|---|---|---|
| `table-with-dv-small/` | `table-with-dv-small` (dir) | **Deletion vector** applied | #320 | 10 raw → **8** rows (DV) |
| `cdf-column-mapping-name-mode/` | `cdf-column-mapping-name-mode.tar.zst` | **Column mapping (name)** | #320 | `col-<uuid>` → `[id,name,value]` |
| `cdf-column-mapping-id-mode/` | `cdf-column-mapping-id-mode.tar.zst` | **Column mapping (id)** — #317 parked in #325 | #320 | `col-<uuid>` → `[id,name,value]` |
| `basic_partitioned/` | `basic_partitioned` (dir) | **Partitioned** (`letter`), 6 data files, minRV1 | #319, #321 | `[letter,number,a_float]`, 6 rows |
| `multi-part-stats/` | `v1-multi-part-struct-stats-only` (dir) | **Multi-file + per-file stats** (5 files) | #321 | `[id,value]`, 5 rows |
| `stats-all-types/` | `stats-writing-all-types/delta` | **Broad types**: `array` maps to text-rendered VARCHAR, `map`/`struct`/`binary` refused per column (#350); declares `timestampNtz` (mapped to Exasol TIMESTAMP, not gated) +`columnMapping` | #322 (types, closed) | 16 cols, 13 mappable, 4 rows |
| `unshredded-variant/` | `unshredded-variant.tar.zst` | **Variant** `variantType-preview` + nested variant/array/struct/map | #510 (read), was #322 (fail-loud) | reads in kernel, 102 rows; `id` queryable, the six variant-bearing columns refused per column |
| `type-widening/` | `type-widening` (dir) | **Type widening** `typeWidening-preview` (+`timestampNtz`); numeric/decimal widening, read across the widening boundary | #349 (read), was #322 (fail-loud) | reads in kernel, 2 rows; 11 of 13 columns queryable, `byte_decimal`/`short_decimal` refused per column (outside the protocol's supported list) |

All verified over SeaweedFS/S3 during the spike: `UC resolve → UC vend static creds →
delta-kernel-rs read with a client-side SeaweedFS endpoint override`.

**#322 gating note:** the delta-kernel reader *reads* the "unsupported" tables
(`variantType`, `typeWidening`, `timestampNtz`) without error — so #322's fail-loud
check could not rely on the kernel erroring. #322 shipped a plan-time gate that
inspects the Delta `protocol.readerFeatures` directly, independently of kernel
capability. The gate is default-DENY and refuses every reader feature outside its
allow-list (`delta/delta-reader-feature-gating`), including any feature a future
`delta_kernel` upgrade adds. No vendored fixture is refused by the gate. `timestampNtz` sits on the
allow-list, so `stats-all-types` resolved the "gate vs. map to Exasol TIMESTAMP"
question in favor of mapping — the column reads as Exasol TIMESTAMP, not a
refusal.

**#349 note:** `typeWidening`/`typeWidening-preview` moved from the refused set
to the allow-listed, readable set (issue #349). The fixture's data is read
across the widening boundary rather than refused as a whole; per-column
refusal instead applies to any recorded `delta.typeChanges` entry outside the
Delta protocol's supported-pair list — two of this fixture's thirteen entries
(`byte_decimal`, `short_decimal`) fall outside that list and stay refused,
while the other eleven are queryable at their widened types.

**#510 note:** the variant reader features moved onto the allow-list. Each
`variant`-bearing column is refused per column (`delta/delta-type-mapping`), so
`unshredded-variant` reads its `id` column.

Separately, `stats-all-types`'s `array`, `map`, `struct`, and `binary` columns
are classified per COLUMN, not per table: `array` of a mappable element type
maps to text-rendered VARCHAR, while `map`, `struct`, and `binary` are each
refused individually, citing issue #350 (real JSON rendering for those types
is future work, not #322's original closed scope).

## Why these tables were vendored

When the harness was built (spike #325), delta-rs (the `deltalake` Python package)
could neither write nor read deletion vectors or column mapping, so the prebuilt
kernel test tables were the quickest reliable source for those two features. They
are tiny (~64 KB total) and seed without a network call.

Vendoring is not the rule for new fixtures. See the next section.

## Direction: Spark authors new Delta fixtures

New Delta fixtures should be written by Apache Spark at bring-up, the way
`scripts/spark-fixtures/` writes the Iceberg ones. The vendored tables above stay
until a Spark-authored fixture replaces them.

- Image: `exadockerci4/spark-lakehouse:spark4.1.4-delta4.4.1-uc0.7.0-r2` (Spark
  4.1.4, Delta Lake 4.4.1, the Unity Catalog 0.7.0 Spark connector, and hadoop-aws,
  all baked in).
- Spark creates the table through Unity Catalog (`io.unitycatalog.spark.UCSingleCatalog`),
  so the catalog entry carries the properties a real writer sets. This covers
  catalog-managed tables (`TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')`).
- OSS Unity Catalog vends no S3 endpoint, so the Spark job sets
  `spark.hadoop.fs.s3a.endpoint` to SeaweedFS and enables path-style access itself.
- A hand-written log line remains only for a state no writer produces, as a small
  edit on top of a Spark-written table. Spark publishes every commit at once, so a
  commit that exists only under `_delta_log/_staged_commits/` needs its published
  copy deleted, and a published commit the catalog never ratified is written by hand.

## Modifications from upstream

- `.crc` sidecar files stripped (Delta ignores them; keeps the tree clean).
- `cdf-column-mapping-name-mode/_change_data/` (CDF change-data files) removed —
  not read by a plain snapshot scan; re-added only if a CDF test needs it.

## A note for later issues

- `cdf-table-with-dv` (the single-file tarball) is a poor DV fixture: it reads
  **10** rows (no DV at its latest snapshot). Use `table-with-dv-small` for a
  DV-applied assertion.
