# Feature: Delta Plan-Time File Pruning

The adapter translates the soundly translatable parts of the Exasol WHERE predicate into a `delta_kernel` predicate, and `delta_kernel` skips the data files whose partition values or logged statistics rule out every matching row. The full predicate stays applied above the scan and is the only source of row-level correctness.

## Background

* `delta_kernel` decides which files the translated predicate skips, on partition values and on per-file statistics alike. The engine reads no statistic and filters the file list no further. Which files `delta_kernel` keeps is its own behavior and is not tested here.
* No statistic reaches the scan UDF. The pushdown SQL carries the same file entries whether or not a filter pruned them.
* Pruning is sound but not complete. A node that cannot be translated soundly is dropped (`file-planning/pushdown-file-pruning`), so the scan opens more files and never skips a file that could hold a matching row.
* Delta protocol "Per-file Statistics" requires `maxValues` to be greater than or equal to, and `minValues` less than or equal to, all valid values in the file. A writer that emits a bare string prefix as a maximum would defeat the bound, and no reader can detect it. This is a protocol-trust assumption shared by every Delta reader.
* Exasol delivers upper-cased column names. A filter column resolves through the binding key `createVirtualSchema` recorded in its column note (`vs-adapter/column-source-notes`): the physical name in `name` mode, the field id in `id` mode, and the declared name, ignoring letter case, without column mapping.

## Scenarios

### Scenario: An IN list prunes as an OR-chain of equalities and never as an empty junction

* *GIVEN* a filter whose WHERE clause is an IN list of constants over a column the translator can resolve
* *WHEN* the adapter translates it for a Delta table
* *THEN* the translation SHALL be a disjunction of equalities, one per list element, and MUST NOT be `delta_kernel`'s native IN predicate, because `delta_kernel` skips no file for that predicate
* *AND* an IN list in which ANY element fails to convert SHALL yield NO predicate, because keeping a subset of the alternatives narrows the constraint beyond what the request implies

### Scenario: A literal is typed from the column's Delta type or its node is dropped

* *GIVEN* filters carrying comparisons over Delta columns spanning the integer, string, floating-point, decimal, boolean, date, timestamp, and timezone-adjusted timestamp types
* *WHEN* the adapter translates each comparison against the resolved column's own Delta type
* *THEN* each literal SHALL become the `delta_kernel` scalar of that column's type, and a literal whose request type cannot represent that column's type SHALL yield NO predicate for its node rather than a coerced or reinterpreted value
* *AND* a timestamp literal SHALL become microseconds since the epoch and a date literal days, through the shared converter of `file-planning/pruning-predicate-translation`
* *AND* a comparison whose column sits on the right of the literal SHALL translate with the operator flipped
* *AND* a column the table's schema does not declare, or whose Delta type is not a primitive, SHALL yield no predicate for its node

### Scenario: A filter column resolves through its declared binding key

* *GIVEN* a `name`-mode column-mapped Delta table whose current schema displays the physical column recorded for declared column `id` under the name `value`
* *WHEN* the adapter resolves a filter on `ID`
* *THEN* the filter SHALL resolve to the current field holding `id`'s recorded physical name, displayed as `value`
* *AND* a filter on a declared column whose physical name the current schema no longer carries SHALL yield no predicate

### Scenario: Pruning reaches every request shape and changes no result end to end

* *GIVEN* the seeded Delta fixtures `unity.delta_e2e.basic_partitioned`, partitioned by `letter` across six data files holding six rows, and `unity.delta_e2e.multi_part_stats`, five delete-free unpartitioned data files holding five rows whose per-file statistics are disjoint
* *WHEN* the suite issues a partition-column equality against the first, a stats-excluded range predicate against the second, and the same predicates again as a single-table scan, as an aggregate, and as one leg of a broadcast join
* *THEN* the generated pushdown SQL SHALL carry FEWER data files than the table's active file count for each pruning predicate
* *AND* the rows each query returns SHALL be identical to the rows the same query returns with pruning inert, so pruning is observable in the plan and invisible in the result
* *AND* every request shape SHALL prune the same way, because the adapter prunes each table reference with that reference's own filter for a single-table scan and for each join leg alike (`file-planning/pushdown-format-neutral-resolution`)
* *AND* a join SHALL prune each side by that side's OWN side-local predicate, and MUST NOT apply one side's predicate to the other's file list

### Scenario: Delta pruning keeps every file with a matching row for every filter shape

* *GIVEN* a virtual schema over a partitioned Delta table whose files differ in partition value, per-file statistics, per-row-group bounds, per-page bounds, and NULL content, including a NULL partition value and a file whose statistics-only column is NULL in every row, and a native Exasol table that holds the same rows
* *WHEN* queries apply `NOT` over `AND`, `OR`, `NOT`, `IN`, `BETWEEN`, `IS NULL`, and `IS NOT NULL` on the partition column, the statistics-only column, and both, with a `LIKE` that starts with a wildcard, a scalar function, or a predicate the DataFusion dialect declines as the untranslatable side
* *THEN* each query SHALL return the native table's rows, and the scanned files SHALL include every file that holds a matching row
* *AND* a `NOT` over a partly translated predicate (`file-planning/pushdown-file-pruning`) MUST NOT prune by its negation, while for a fully translated predicate the scanned files SHALL be exactly the files `delta_kernel` keeps, so a change that stops handing it the predicate fails
* *AND* a query that scans no file SHALL take the empty-result route, and every other query SHALL apply its predicate in the scan or in the adapter's outer `WHERE`, never drop it
