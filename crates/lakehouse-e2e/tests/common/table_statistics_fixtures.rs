//! Ground truth for the Spark table statistics fixture. Must stay in lockstep with
//! `scripts/spark-fixtures/create_table_statistics_fixture.sql`. Theta sketches are exact at
//! these cardinalities, so each `ndv` equals the true distinct count.

pub const NAMESPACE: &str = "table_stats";

/// `k` 1..=20, `name` `'n' || (k % 4)`. Statistics for every column at the first snapshot, then
/// recomputed for `k` only after a second write.
pub const DIM_TABLE: &str = "stats_dim";
pub const DIM_ROWS: i64 = 20;
/// The recomputed count at the current snapshot.
pub const DIM_K_NDV: u64 = 20;
/// The first snapshot's count, which no later entry replaces.
pub const DIM_NAME_NDV: u64 = 4;

/// `id` 1..=20000, `k = id % 5 + 1`, a 64-character pad. Statistics for `k` only.
pub const FACT_TABLE: &str = "stats_fact";
pub const FACT_ROWS: i64 = 20_000;
pub const FACT_K_NDV: u64 = 5;

/// `k` 1..=3, no statistics.
pub const NONE_TABLE: &str = "stats_none";
