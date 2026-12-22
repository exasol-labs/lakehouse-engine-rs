# Feature: EXPORT INTO SCRIPT Source Rows

A user exports an Exasol table, a query over virtual schema tables, or a query that joins both, with `EXPORT ... INTO SCRIPT <schema>.LAKEHOUSE_EXPORT`. Exasol runs the same script as the writer over the source rows. The writers write the rows into the Iceberg table that `TABLE_NAME` names, which they create or append to, and Exasol reports the number of written rows as the statement's row count.

## Background

* Statement, options, and writer count: export/export-options § Background.
* "Read through a virtual schema" means a `SELECT` over a virtual schema that the same CONNECTION backs and that lists the table.
* A source with no rows reaches no writer. It creates no table, adds no snapshot to an existing table, and has its columns checked by no writer, so a zero-row source with a `TIMESTAMP(7)` to `TIMESTAMP(9)` column, or with columns that an existing table does not accept, also succeeds with a row count of 0. Under the Lakekeeper permission check such an export still needs the right on its target: access-control/export-permission-check.

## Scenarios

### Scenario: A filtered query exports only the rows it returns

* *GIVEN* an Exasol table with 1,000 rows
* *WHEN* a user exports a query over that table whose filter matches a strict subset of the rows
* *THEN* the statement's row count SHALL equal the number of rows the query returns
* *AND* the new table, read through a virtual schema, SHALL hold exactly the rows the query returns

### Scenario: A join of a virtual schema table and an Exasol table exports the joined rows

* *GIVEN* a virtual schema table and an Exasol table that share a join key
* *WHEN* a user exports a query that joins the two tables
* *THEN* the statement's row count SHALL equal the row count of the same query run as a `SELECT`
* *AND* the new table, read through a virtual schema, SHALL hold the rows that `SELECT` returns

### Scenario: An empty source exports zero rows

* *GIVEN* a query that returns no rows
* *WHEN* a user exports it into a table that does not exist, or into an existing table whose columns do not match the query's
* *THEN* the statement SHALL succeed with a row count of 0
* *AND* the export SHALL NOT create the table, and SHALL add no snapshot to the existing table

### Scenario: A whole-table export writes every source row

* *GIVEN* an Exasol table with 1,000 rows
* *WHEN* a user runs `EXPORT <table> INTO SCRIPT <schema>.LAKEHOUSE_EXPORT WITH CATALOG_CONNECTION = '<connection>' TABLE_NAME = '<namespace>.<new table>'`
* *THEN* the statement's row count SHALL be 1,000
* *AND* the new table, read through a virtual schema, SHALL hold the same 1,000 rows, each exactly once

### Scenario: A column-list export writes only the listed columns

* *GIVEN* an Exasol table with several columns and 1,000 rows
* *WHEN* a user exports `<table> (<a subset of its columns>)`
* *THEN* the statement's row count SHALL be 1,000
* *AND* the new table SHALL have only the listed columns, in list order, and hold all 1,000 rows
