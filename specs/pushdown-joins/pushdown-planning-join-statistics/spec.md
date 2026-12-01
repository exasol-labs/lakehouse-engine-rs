# Feature: Pushdown Planning, Join Column Statistics

On a join request the adapter collects the estimated number of distinct values (NDV) of the columns that the join conditions and the filters read, and writes them to its debug log. No planning decision reads them, so every join plan is the one the byte rules of `pushdown-joins/pushdown-planning-join` choose.

## Background

* A join leg and its relation alias are defined in `pushdown-joins/pushdown-planning-join`. Join conditions and filter conjuncts are defined in `pushdown-joins/pushdown-planning-join-condition-filters`.
* A leg's statistics columns are the columns of that leg that a join condition, a top-level WHERE conjunct, or a filter conjunct of an `ON` reads.
* Each leg's table answers the counts of the asked columns as `file-planning/column-distinct-counts` states.
* The adapter's debug log is its script output at `debug` level. The `%udf_debug_level debug` directive in the adapter script source enables it, and a session reads it through `SCRIPT_OUTPUT_ADDRESS`.

## Scenarios

### Scenario: A join request collects the counts of each leg's join and filter columns

* *GIVEN* a `pushdown` request whose `from` clause is a join of two or more legs, with join conditions and a WHERE filter
* *WHEN* the adapter plans the request
* *THEN* the adapter SHALL ask each leg's table for the counts of that leg's statistics columns, and for no other column
* *AND* the adapter SHALL ask every leg, whichever plan serves the request: a broadcast fan-out, one fan-out per leg, or the empty result
* *AND* the adapter MUST NOT wait for one leg's answer before it asks the next leg, so the Glue statistics calls of several Glue Hive legs are in flight together
* *AND* each occurrence of a table joined to itself SHALL be asked on its own, with its own statistics columns
* *AND* a leg without a statistics column SHALL be asked nothing

### Scenario: A request without a join collects no counts

* *GIVEN* a `pushdown` request over one table, with a filter, of any shape: a row scan, a top-N, or an aggregate
* *WHEN* the adapter plans the request
* *THEN* the adapter SHALL ask the table for no count
* *AND* a Glue Hive table SHALL receive no `GetColumnStatisticsForTable` call

### Scenario: The adapter logs the collected counts at debug level

* *GIVEN* a join `pushdown` request, an adapter script whose source sets `%udf_debug_level debug`, and a session that reads script output
* *WHEN* the adapter plans the request
* *THEN* the adapter SHALL write one debug log line per leg, holding the leg's relation alias, its virtual table name, and each statistics column of the leg with its count, or with a marker that the column has no count
* *AND* at the default debug level the adapter SHALL write no such line, and SHALL still collect the counts
* *AND* a log line that cannot be written MUST NOT fail the request

### Scenario: Collected counts change no join plan

* *GIVEN* join `pushdown` requests over tables that hold statistics, including a join whose smaller leg by bytes has the higher count on its join key
* *WHEN* the adapter plans each request
* *THEN* the adapter SHALL choose the broadcast pair, its dimension, and the unified unaccelerated fallback by the rules of `pushdown-joins/pushdown-planning-join` and `pushdown-joins/pushdown-planning-join-multi-way` alone
* *AND* the pushdown SQL and the scan spec SHALL carry no count
* *AND* the returned rows SHALL equal native Exasol evaluation of the same query

### Scenario: A failed statistics call fails the join request

* *GIVEN* a join `pushdown` request with a Glue Hive leg, and a `GetColumnStatisticsForTable` call that fails after its retries, such as for credentials that lack `glue:GetColumnStatisticsForTable`
* *WHEN* the adapter plans the request
* *THEN* the request SHALL fail with the Glue client's error, which names the operation and the table (`glue/glue-catalog-client-failures`, "A failed Glue call names the operation, the subject, and the cause")
* *AND* the adapter MUST NOT plan the join without the counts
* *AND* a request over that one table without a join SHALL succeed with the same credentials
* *AND* a join of Glue Iceberg tables SHALL succeed with the same credentials
