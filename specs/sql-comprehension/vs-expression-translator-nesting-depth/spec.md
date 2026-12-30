# Feature: VS Expression Translator, Nesting Depth

Keeps the scan SQL of a pushed expression about as deeply nested as the query, so long chains and deep nesting that native Exasol runs also run through a virtual schema, and an expression too deep for the scan runs in Exasol instead of failing.

## Background

* The scan parses every pushed expression (select-list item, filter, aggregate argument, group key, ORDER BY key, join-leg filter) from the SQL text the adapter renders, with DataFusion's parser, which stops past its session's recursion limit.
* The adapter reads a pushdown request whose JSON nests up to 4,096 levels. Exasol sends each operator or function call as a node object with an `arguments` array, two JSON levels per nesting step.
* The nesting cap is 128 levels of that parser's recursion, counted over one rendered expression alone. The scan session's parser limit is 192, which leaves 64 levels for the scan statement's own wrapping.
* The size budget is 1 MiB of rendered scan SQL per expression node. Some scan renderings, such as the NULL guard of `GREATEST` and `LEAST`, repeat an operand, so nesting them grows the SQL exponentially.
* Exasol sends `a || b || c` as nested `CONCAT` nodes and `a + b + c` as nested `ADD` nodes. `sql-functions/vs-expression-translator-concat` and `sql-comprehension/vs-expression-translator-scalar-ops` give their flat renderings.
* An expression the scan does not compute takes the path's fallback, which computes it in Exasol (`pushdown-types/pushdown-planning-scan-text-conversion`).

## Scenarios

### Scenario: A long operator chain computes in the scan

* *GIVEN* a virtual table with a string column `name` and an integer column `id`, and a native table holding the same rows
* *WHEN* a query uses a chain of 25 or of 1,000 terms of `name || name || ...` in the select list or in `WHERE ... IS NOT NULL`, of 50, of 1,000, or of as many terms as the adapter's 4,096 JSON levels admit (about 2,000) of `id + id + ...` or `id - id - ...` in the select list or as the argument of `SUM`, of 1,000 terms of `score + score + ...` over a DOUBLE column `score`, or of 1,000 comparisons joined by `AND` or by `OR` in the WHERE clause
* *THEN* the adapter SHALL read the pushdown request of the query
* *AND* `EXPLAIN VIRTUAL` SHALL show the chain in the scan spec, not in an Exasol wrapper
* *AND* the query SHALL return the native table's rows
* *AND* the query MUST NOT fail with a parser recursion error or a crashed UDF VM

### Scenario: Nested functions within the nesting cap compute in the scan

* *GIVEN* a virtual table with a string column `name`, and a native table holding the same rows
* *WHEN* a query selects `LOWER(LOWER(...(name)...))` nested 30 deep with `COUNT(*)`, grouped by the same expression
* *THEN* `EXPLAIN VIRTUAL` SHALL show the expression as a group key of the scan spec
* *AND* the query SHALL return the native table's groups and counts

### Scenario: An expression nested past the nesting cap runs in Exasol

* *GIVEN* a virtual table with an integer column `id`, and a native table holding the same rows
* *AND* an expression whose rendered scan SQL nests past the nesting cap, such as `ABS(ABS(...(id)...))` nested 150 deep
* *WHEN* a query uses the expression in the select list, as a WHERE conjunct joined by `AND` to a conjunct the scan computes, as the argument of `SUM`, or as a `GROUP BY` key
* *THEN* the adapter SHALL decline the expression at plan time, so `EXPLAIN VIRTUAL` SHALL show it in the Exasol wrapper and not in the scan spec
* *AND* a declined WHERE conjunct SHALL run in the wrapper's WHERE while the other conjunct SHALL stay in the scan filter, as `pushdown/pushdown-declined-filter-self-apply` states, and the aggregation, grouping, ordering, and limit of such a query SHALL run in the wrapper
* *AND* the query SHALL return the native table's rows

### Scenario: An expression whose scan SQL outgrows the size budget runs in Exasol

* *GIVEN* a virtual table with an integer column `id`, and a native table holding the same rows
* *AND* an expression whose scan SQL would take far more than the size budget, either because its rendering repeats operands at every level, such as `GREATEST(GREATEST(...(id, 1)..., 1), 1)` nested 40 deep, or because one node holds many operands that each fit the budget, such as a `GREATEST` or `||` over thousands of long operands, or an `IN` list or simple `CASE` whose rendering repeats a long subject once per value or arm
* *WHEN* a query selects the expression
* *THEN* the adapter SHALL decline the expression once the SQL a node would assemble, its operands' rendered sizes counted as often as its rendering copies them, would pass the size budget, before it renders a further operand or assembles that node, so no rendered string grows past the budget
* *AND* `EXPLAIN VIRTUAL` SHALL show the expression in the Exasol wrapper and not in the scan spec
* *AND* the query SHALL return the native table's rows, and the adapter MUST NOT exhaust its memory

### Scenario: The scan names the cause when its SQL nests past the parser limit

* *GIVEN* a scan spec whose rendered SQL nests past the scan session's parser limit, which the adapter does not produce
* *WHEN* the scan UDF plans it on the raw-scan, partial-aggregate, or grouped-partial-aggregate path
* *THEN* the scan SHALL fail with an error that says the pushed expression nests deeper than the scan's parser limit, names the limit, and names the path
* *AND* the error MUST NOT be DataFusion's bare `RecursionLimitExceeded` text

### Scenario: A pushdown request nested past the adapter's JSON depth limit fails naming the limit

* *GIVEN* a pushdown request whose JSON nests deeper than 4,096 levels
* *WHEN* the adapter reads it
* *THEN* the adapter SHALL fail the request with an error that says the request nests deeper than 4,096 levels and names that limit
* *AND* the adapter MUST NOT crash its UDF VM

### Scenario: A filter past the size budget runs whole in Exasol

* *GIVEN* a virtual table with an integer column `id` holding the value 1, and a native table holding the same rows
* *AND* a WHERE whose conjunct guards a division by `id - 1`, such as `<expression past the size budget> <> 1 AND 1 / (id - 1) > 0`, or whose conjuncts each fit the size budget but together pass it
* *WHEN* a query applies the WHERE
* *THEN* the adapter SHALL apply the whole WHERE in the Exasol wrapper, and the scan spec SHALL carry no filter
* *AND* an `IN` list or simple `CASE` that renders as written SHALL count its subject once, so `id IN (2, 3, ..., 1101) AND 1 / (id - 1) > 0` keeps both conjuncts in the scan
* *AND* the query SHALL return the native table's rows
