# Feature: VS Expression Translator, String Functions

Translates Exasol's string scalar functions in both dialects, and the integer conversion, negative-length, and `SUBSTR` start rules by which the scan matches Exasol. `sql-functions/vs-expression-translator-scalar-fns` owns the walker, the verbatim rule, and the function table these rules use, and `sql-functions/vs-expression-translator-concat` covers `CONCAT`.

## Background

* The shared rules of `sql-functions/vs-expression-translator-scalar-fns` apply: one walker for both dialects, the verbatim rendering in the Exasol dialect, and one declaration per function name.
* In the DataFusion dialect a string function lower-cases to the DataFusion function of the same name, except `LENGTH`→`character_length`, `INSTR`/`LOCATE`→`strpos` with reordered operands, `UNICODE`→`ascii`, and `UNICODECHR`→`chr`.
* `pushdown-types/pushdown-planning-scan-text-conversion` owns which argument types reach a string function.

## Scenarios

### Scenario: String scalar functions translate to DataFusion string calls

* *GIVEN* a `function_scalar` node named `CONCAT`, `LENGTH`, `LOWER`, `UPPER`, `SUBSTR`, `TRIM`, `LTRIM`, `RTRIM`, `REPLACE`, `REPEAT`, `REVERSE`, `LPAD`, `RPAD`, `ASCII`, `CHR`, `INITCAP`, `LEFT`, `RIGHT`, `TRANSLATE`, `INSTR`, `LOCATE`, `OCTET_LENGTH`, `UNICODE`, or `UNICODECHR`
* *WHEN* the adapter renders the node for the scan
* *THEN* the scan SQL SHALL call the DataFusion function of the same lower-cased name over the rendered arguments in order, except `LENGTH`→`character_length`, `INSTR`/`LOCATE`→`strpos` (string first, then substring), `UNICODE`→`ascii`, and `UNICODECHR`→`chr`, and except the `SUBSTR` start, which follows the scenario "A SUBSTR start of zero or below follows Exasol's rules"
* *AND* a call that returns text SHALL be wrapped as `nullif(<call>, '')`, per `pushdown-types/pushdown-planning-scan-empty-string`
* *AND* an `INSTR` or `LOCATE` node with more than two arguments SHALL decline, because `strpos` takes no start position or occurrence
* *AND* `CONCAT` SHALL follow `sql-functions/vs-expression-translator-concat`, and `REPLACE` and a call with a NULL argument SHALL follow `pushdown-types/pushdown-planning-scan-empty-string`

### Scenario: String scalar functions render verbatim in the Exasol dialect

* *GIVEN* a VS expression node of type `function_scalar` named with one of the string functions listed in the preceding scenario, `CONCAT` excepted
* *WHEN* `render_expression_exasol` processes the node
* *THEN* the translator SHALL return `<NAME>(<args_sql>)` using the function's own uppercased Exasol name and its arguments in the order received, with no name mapping and no operand reordering
* *AND* `INSTR` and `LOCATE` in particular MUST keep Exasol's own argument order and MUST NOT render as `strpos(...)`, which Exasol rejects with `function or script STRPOS not found` (SQL code 42000)
* *AND* an `INSTR` or `LOCATE` node carrying Exasol's optional start-position or occurrence argument SHALL render with that argument forwarded unchanged, because Exasol's native function accepts it
* *AND* the DataFusion-dialect rendering of every listed name MUST remain byte-identical to the preceding scenario

### Scenario: A string function's numeric argument converts to an integer as Exasol rounds it

* *GIVEN* a `function_scalar` node named `LPAD`, `RPAD`, `REPEAT`, `LEFT`, `RIGHT`, `SUBSTR`, `CHR`, or `UNICODECHR` whose length, count, start, or code argument is not a non-negative integer literal, such as `RPAD(C_VARCHAR, 2 + MOD(ID, 2))` or `SUBSTR(C_VARCHAR, C_DOUBLE)`
* *WHEN* the typed scan pass renders it in the DataFusion dialect, in a select list, a filter, a GROUP BY key, or an aggregate argument
* *THEN* the translator SHALL render an integer argument as `CAST(arg AS BIGINT)`, and a DECIMAL with a fraction or a DOUBLE as `CAST(round(arg) AS BIGINT)`, so a value halfway between two integers rounds away from zero and `RPAD('ab', 3.5)` returns 4 characters as native Exasol does
* *AND* a non-negative integer literal SHALL keep its rendering, because DataFusion reads it as `Int64`
* *AND* an argument whose type the pass does not know, or a text argument, SHALL decline, so Exasol computes the function

### Scenario: A negative length makes a string function return NULL as Exasol does

* *GIVEN* a pushed `LPAD`, `RPAD`, `LEFT`, or `RIGHT` length, or a `SUBSTR` length, that is negative after rounding
* *WHEN* the scan computes it
* *THEN* the function SHALL return NULL, as native Exasol does
* *AND* the translator SHALL render that length as `CASE WHEN v >= 0 THEN v END` over the converted value `v`, because DataFusion's `left` and `right` count a negative length from the end and its `substr` fails on one

### Scenario: A SUBSTR start of zero or below follows Exasol's rules

* *GIVEN* a pushed `SUBSTR(s, start [, length])` whose start, after rounding, is 0 or negative, as a literal or as a column or expression value
* *WHEN* the scan computes it, in a select list or a filter
* *THEN* a start of 0 SHALL read as 1, so `SUBSTR('TRUCK', 0, 3)` returns `TRU`
* *AND* a negative start SHALL count from the end of `s`, so `SUBSTR('TRUCK', -3)` returns `UCK` and `SUBSTR('TRUCK', -3, 2)` returns `UC`
* *AND* a negative start whose magnitude exceeds the length of `s` SHALL return NULL, so `SUBSTR('TRUCK', -6)` and `SUBSTR('TRUCK', -9, 6)` return NULL
* *AND* the result SHALL equal native Exasol's, although DataFusion's own `substr` returns `TR` and `TRUCK` for the first two calls
