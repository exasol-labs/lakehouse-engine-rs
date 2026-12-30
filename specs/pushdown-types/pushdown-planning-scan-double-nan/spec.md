# Feature: Pushdown Planning, Scan Double NaN

The scan reads a stored NaN as NULL wherever it computes with it, and fails the query when a pushed function computes a NaN or an infinity, so a pushed-down query returns the rows, values, and errors native Exasol returns.

## Background

* Exasol's DOUBLE has no NaN and no infinity: Exasol reads a NaN as NULL, and its functions raise where the result would be non-finite. DataFusion keeps a NaN as a value that sorts above every number and equals itself.
* Iceberg, Delta, and Parquet DOUBLE and FLOAT columns can store NaN. A file's null count does not count it, and a Parquet row group's min and max statistics leave it out.
* The scan emits a stored NaN as NULL, because Exasol counts an emitted NaN in `COUNT(DISTINCT)` although it displays it as NULL. A bare projected column therefore stays bare in the pushed scan SQL.
* The empty-string counterpart of this rule is `pushdown-types/pushdown-planning-scan-empty-string`. Division follows `sql-comprehension/vs-expression-translator-float-div`.

## Scenarios

### Scenario: A filter over a bare DOUBLE column reads a stored NaN as NULL

* *GIVEN* a virtual table whose DOUBLE column `val` stores NaN in some rows, NULL in others, and numbers in the rest, and a DOUBLE column `k`
* *AND* a data file whose row-group statistics for `val` span every number the file stores and leave out its NaNs
* *AND* a WHERE filter that compares the bare column `val` with numeric literals or with `k`, reached from the filter's root through `AND` and `OR` only
* *WHEN* the adapter renders the filter for the scan
* *THEN* each comparison, `IN`, and `BETWEEN` SHALL keep the bare column, so it still prunes data files and row groups by their statistics, and SHALL add that `val` is not NaN, because the scan skips the row check of a row group whose statistics prove that every row matches
* *AND* a filter whose range holds every number of that data file, such as `val BETWEEN -10 AND 300` or `val < 200`, SHALL NOT return a row that stores NaN
* *AND* `val IS NULL` SHALL also hold for NaN, and `val IS NOT NULL` SHALL not, in a filter and in the select list
* *AND* a comparison under `NOT`, or in the select list, SHALL read a NaN in `val` as NULL
* *AND* every such query SHALL return the rows it returns over a native copy of the table

### Scenario: A stored NaN reads as NULL in every computed expression and aggregate

* *GIVEN* the table of the preceding scenario
* *WHEN* a query computes with `val` in the scan
* *THEN* the scan SHALL read a NaN in `val` as NULL inside a function argument, an operator, an aggregate argument, and a `CASE`
* *AND* `COUNT(val)` and `COUNT(DISTINCT val)` SHALL NOT count a row that stores NaN, and `SUM`, `AVG`, `MIN`, `MAX`, `STDDEV`, and `VARIANCE` SHALL skip it
* *AND* `ORDER BY val DESC NULLS LAST LIMIT n` and `ORDER BY val ASC NULLS FIRST LIMIT n` SHALL order a row that stores NaN as NULL
* *AND* `GROUP BY val` SHALL return one NULL group that holds the rows storing NaN and the rows storing NULL
* *AND* a bare `val` in the select list SHALL stay a bare column in the pushed scan SQL
* *AND* every such query SHALL return the rows it returns over a native copy of the table

### Scenario: A null test keeps the files that hold NaNs

* *GIVEN* the table of the preceding scenarios, whose first data file holds NaNs in `val` and no NULL
* *WHEN* a query filters on `val IS NULL` or `NOT (val IS NOT NULL)`
* *THEN* the adapter SHALL keep every data file that holds a NaN in `val`, although its null count is 0
* *AND* the query SHALL count the rows that store NULL and the rows that store NaN, in every data file

### Scenario: A pushed function whose result is not finite fails the query

* *GIVEN* the table of the preceding scenarios and a native copy of it
* *AND* a pushed call of `LN`, `LOG`, `POWER`, `ASIN`, `ACOS`, or `COT`, or a DOUBLE `MULT` or `MOD`
* *WHEN* the call computes a NaN or an infinity for a scanned row, in the select list, in a filter, or in an aggregate argument
* *THEN* the query SHALL fail with an error that contains `numeric value out of range` and names the function
* *AND* native Exasol SHALL fail the same query over the native copy
* *AND* a NULL argument SHALL yield NULL and SHALL NOT fail the query
* *AND* a chain of DOUBLE `MULT` nodes, each the left operand of the next, SHALL check only its outermost product, because a product that turns non-finite stays non-finite under a further multiplication by a non-NULL operand, so an intermediate product that overflows in a row where a later operand is NULL SHALL yield NULL for that row; this needs a product beyond about 1.8e308, an input mission Core Capability 12 counts as no deviation, so `docs/semantic-differences.md` does not list it
* *AND* a call over exact numbers only, such as a DECIMAL `MULT`, SHALL render unchecked, because DataFusion raises on its overflow itself
* *AND* an `EXP`, `SINH`, `COSH`, or `DEGREES` call, or a DOUBLE `ADD` or `SUB`, that overflows SHALL fail the query only where its infinity reaches a projected value or an aggregate, and a filter SHALL compare the infinity, as native Exasol does

### Scenario: An aggregate that computes a NaN fails the query

* *GIVEN* a pushed aggregate that computes a NaN, such as a `SUM` over +Inf and -Inf
* *WHEN* the query runs
* *THEN* the query SHALL fail with an error that contains `numeric value out of range`, as native Exasol fails it
