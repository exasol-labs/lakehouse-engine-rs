<!-- DELTA:CHANGED -->
# Feature: Glue Catalog Client

Reads the AWS Glue Data Catalog API for the `GLUE` catalog kind. The client lists the tables of one Glue database, routes each table to the Iceberg reader, the Parquet reader, or a visible skip, and returns the registered partitions and the column distinct counts of a table. It implements the shared `CatalogClient` trait, so the shared createVirtualSchema listing pipeline lists its tables.
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
## Background

* The client calls `GetTables`, `GetTable`, `GetPartitions`, and `GetColumnStatisticsForTable` through `aws-sdk-glue`, which retries throttling and transient errors, parses the service error code, and corrects its signing time from the service time before it retries.
* The identifier-only listing calls `GetTables` with `AttributesToGet` `NAME`. Glue then returns only each table's name and pages with `NextToken` like an unfiltered call.
* AWS Glue API, `CatalogId`: "If none is provided, the AWS account ID is used by default." Glue rejects an empty value with `400 InvalidInputException "CatalogId ID cannot be empty."`.
* Glue returns service errors as HTTP 400 with a JSON body whose `__type` names the error, including a missing table or database (`EntityNotFoundException`).
* AWS Glue API, `GetPartitions` response `NextToken`: "A continuation token, if the returned list of partitions does not include the last one." Glue can return a non-null `NextToken` after the last page.
* A partition's `Values` are positional against the table's `PartitionKeys`. Hive writes a NULL partition value as the literal `__HIVE_DEFAULT_PARTITION__`.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:NEW -->
### Scenario: Column statistics return the distinct count of each asked column

* *GIVEN* a Hive Parquet table whose Glue column statistics cover a `bigint`, a `double`, a `decimal`, a `string`, a `date`, a `boolean`, and a `binary` column, a partition key with statistics, and one more column and one more partition key without statistics
* *AND* Glue accepts at most 100 column names per `GetColumnStatisticsForTable` call, and reports a column without statistics as an `Errors` entry with the code `EntityNotFoundException` while the call succeeds
* *WHEN* the pushdown asks the client for the distinct counts of named columns of the table
* *THEN* the client SHALL call `GetColumnStatisticsForTable` with the table's database, its name, and the asked column names, with one call per 100 names
* *AND* each column with long, double, decimal, string, or date statistics SHALL take their `NumberOfDistinctValues` as its count
* *AND* a column with boolean or binary statistics, which hold no distinct count, SHALL have no count
* *AND* a column or partition key whose `Errors` entry has the code `EntityNotFoundException` SHALL have no count, and the call SHALL succeed
* *AND* the client SHALL ask for a partition key as it asks for any other column, because Glue answers both alike
* *AND* an `Errors` entry with any other code SHALL fail the call with an error naming the operation, the table, the column, and the code
* *AND* a failed call SHALL be worded per the scenario "A failed Glue call names the operation, the subject, and the cause", so missing `glue:GetColumnStatisticsForTable` permission names that operation
<!-- /DELTA:NEW -->
