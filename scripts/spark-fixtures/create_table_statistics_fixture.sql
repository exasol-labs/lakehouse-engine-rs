-- Ground truth, in lockstep with crates/lakehouse-e2e/tests/common/table_statistics_fixtures.rs:
--   rest_catalog.table_stats.stats_dim   k 1..=20, name 'n' || (k % 4): statistics for every
--     column at its first snapshot (k 1..=10: k 10, name 4), then k 11..=20 appended and the
--     statistics recomputed for k only (k 20). name keeps the first snapshot's count.
--   rest_catalog.table_stats.stats_fact  id 1..=20000, k = id % 5 + 1, a 64-character pad:
--     statistics for k only (5). Larger than stats_dim in bytes, with the lower count on k.
--   rest_catalog.table_stats.stats_none  k 1..=3, no statistics.

CREATE NAMESPACE IF NOT EXISTS rest_catalog.table_stats;

DROP TABLE IF EXISTS rest_catalog.table_stats.stats_dim;
DROP TABLE IF EXISTS rest_catalog.table_stats.stats_fact;
DROP TABLE IF EXISTS rest_catalog.table_stats.stats_none;

CREATE TABLE rest_catalog.table_stats.stats_dim (k BIGINT, name STRING) USING iceberg;

INSERT INTO rest_catalog.table_stats.stats_dim
SELECT /*+ REPARTITION(1) */ id, concat('n', id % 4) FROM range(1, 11) AS t(id);

CALL rest_catalog.system.compute_table_stats(table => 'table_stats.stats_dim');

INSERT INTO rest_catalog.table_stats.stats_dim
SELECT /*+ REPARTITION(1) */ id, concat('n', id % 4) FROM range(11, 21) AS t(id);

CALL rest_catalog.system.compute_table_stats(table => 'table_stats.stats_dim', columns => array('k'));

CREATE TABLE rest_catalog.table_stats.stats_fact (id BIGINT, k BIGINT, pad STRING) USING iceberg;

INSERT INTO rest_catalog.table_stats.stats_fact
SELECT /*+ REPARTITION(1) */ id, id % 5 + 1, sha2(cast(id AS STRING), 256)
FROM range(1, 20001) AS t(id);

CALL rest_catalog.system.compute_table_stats(table => 'table_stats.stats_fact', columns => array('k'));

CREATE TABLE rest_catalog.table_stats.stats_none (k BIGINT) USING iceberg;

INSERT INTO rest_catalog.table_stats.stats_none
SELECT /*+ REPARTITION(1) */ id FROM range(1, 4) AS t(id);
