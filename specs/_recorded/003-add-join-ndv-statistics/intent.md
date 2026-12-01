# Intent: add-join-ndv-statistics

## Interview

- Q: What does "report only" mean? → A: NDV is available where the join planner can later decide on it. No decision reads it now.
- Q: Which sources? → A: All three: Iceberg, Unity Catalog, Glue.
- Q: Stale Iceberg statistics? → A: The newest available per column.
- Q: Glue Hive: all columns at load, or asked columns on joins? → A: Join keys and filter columns, so only Glue Hive tables in joins pay the call.
- Q: Design? → A: One clear, concise view whatever the source. Keep it simple.
- Q: A failed Glue statistics call? → A: It fails the query, after the retries every Glue call has. No invisible degradation.
- Q: Does the join planner ask in this plan? → A: Yes, in parallel, so the Glue requests of several tables run in parallel. It prints the values to the udf log.

## Directions

- [D1] A Glue Iceberg table answers from its Iceberg metadata and sends no Glue statistics call; the spike found Spark-written Iceberg statistics only there.
- [D2] NDV is the raw source value, with no cap at the row count; the cap lands with the first decision that reads NDV.
- [D3] The log line is written at `debug` level, enabled by `%udf_debug_level debug` on the adapter script, as scan telemetry is; the default level stays silent.
- [D4] Each leg asks on its own, so a Glue Hive self-join sends one statistics call per leg; sharing answers between legs adds state for a rare case.
- [D5] The E2E proof reads the adapter's log through `SCRIPT_OUTPUT_ADDRESS` during `EXPLAIN VIRTUAL`, a new E2E oracle that `specs/testing.md` gains; nothing else shows a value that no plan reads.
- [D6] `(#711)` stays open: its criteria "the chosen rule changes the plan" and "`docs/query-guide.md` describes how statistics affect join planning" belong to the follow-up plan, so the implementing PR does not close it.
- [D7] A Unity Catalog `distinctCount` property is read as the catalog states it, for Delta and Parquet tables alike; the properties carry no snapshot to check it against.
