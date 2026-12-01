# Feature: Column Distinct-Value Counts

A loaded table answers, for a set of its columns, the estimated number of distinct values (NDV) of each, read from statistics that its table format or catalog already holds. The join planner asks for them (`pushdown-joins/pushdown-planning-join-statistics`).

## Background

* The answer holds one count per asked column. A column without a usable statistic has no count, and that is never an error.
* A count is the value the source states: an estimate, not capped at the table's row count, with no freshness attached. It never changes the rows a query returns.
* A table is loaded once per statement (`file-planning/pushdown-statement-state`), and each reference asks the loaded table with its own columns.
* Iceberg table spec, Table Statistics: "Statistics are informational. A reader can choose to ignore statistics information." Its blob metadata holds `fields`, "Ordered list of fields, given by field ID, on which the statistic was calculated.", `sequence-number`, "Sequence number of the Iceberg table's snapshot the blob was computed from.", and `properties`, "Additional properties associated with the statistic."

## Scenarios

### Scenario: An Iceberg table answers from the statistics in its loaded metadata

* *GIVEN* an Iceberg table, loaded through an Iceberg REST catalog or through Glue, whose metadata `statistics` list holds an entry with one `apache-datasketches-theta-v1` blob per column, each naming one field id and carrying an `ndv` property
* *WHEN* a reference asks the table for the counts of some of its columns
* *THEN* each asked column whose field id a blob names SHALL take that blob's `ndv` as its count
* *AND* a column that no blob names SHALL have no count
* *AND* the adapter SHALL send no request to answer: no catalog request, no read of the file an entry's `statistics-path` names, and no Glue `GetColumnStatisticsForTable` call

### Scenario: An Iceberg column takes its newest statistic at or before the loaded snapshot

* *GIVEN* an Iceberg table whose statistics were computed for every column at one snapshot, that then received a write, and whose statistics were then computed again for one column only
* *WHEN* a reference asks for the counts of every column, whether or not the catalog's answer still lists the older snapshot under `snapshots`
* *THEN* each column SHALL take the `ndv` of the blob with the highest `sequence-number` among the blobs that name it and whose `sequence-number` is not above the loaded snapshot's
* *AND* the recomputed column SHALL take its newer count, and every other column SHALL keep the count of the older entry
* *AND* a blob whose `sequence-number` is above the loaded snapshot's SHALL give no count
* *AND* a table without a current snapshot SHALL answer no count

### Scenario: An Iceberg statistics blob that states no usable count is ignored

* *GIVEN* an Iceberg table whose statistics hold a blob of another type, a theta blob that names two fields, a theta blob without an `ndv` property, and a theta blob whose `ndv` is not a non-negative integer
* *WHEN* a reference asks for the counts of the columns those blobs name
* *THEN* none of those blobs SHALL give a count
* *AND* none of them SHALL fail the request

### Scenario: A Unity Catalog table answers from its table properties

* *GIVEN* a Delta table and a Parquet table in Unity Catalog whose table properties hold `spark.sql.statistics.colStats.<column>.distinctCount` for some of their columns
* *WHEN* a reference asks either table for the counts of some of its columns
* *THEN* each asked column whose property is present SHALL take the property's value as its count, with `<column>` matched against the column's name in the catalog
* *AND* a column without the property, or whose value is not a non-negative integer, SHALL have no count
* *AND* the adapter SHALL send no request to answer, because the table load already carries the properties (`unity-catalog/unity-catalog-client-table-properties`)

### Scenario: A Glue Hive table asks Glue for the asked columns

* *GIVEN* a Hive Parquet table in Glue that holds column statistics for some of its columns
* *WHEN* a reference asks the table for the counts of some of its columns
* *THEN* the adapter SHALL ask Glue for the statistics of exactly the asked columns (`glue/glue-catalog-client`, "Column statistics return the distinct count of each asked column")
* *AND* each asked column SHALL take the count Glue returns for it, and a column for which Glue returns none SHALL have no count
* *AND* a reference that asks for no column SHALL send no Glue call
* *AND* a failed Glue call SHALL fail the request, and the adapter MUST NOT answer without it

### Scenario: A table whose source holds no statistics answers no count

* *GIVEN* a direct-storage Parquet table, and an Iceberg, Delta, or Unity Catalog Parquet table whose metadata and properties hold no statistics
* *WHEN* a reference asks the table for the counts of some of its columns
* *THEN* the table SHALL answer no count for any column
* *AND* the adapter SHALL send no request to answer
