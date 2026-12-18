# Feature: VS Expression Translator, Scalar Functions

Extends the VS expression translator (`sql-comprehension/vs-expression-translator`) with named scalar function translation: math functions, the modulo operator, string functions, CASE expressions, and the NULLIF and COALESCE shorthands. `vs-expression-translator-scalar-ops` covers the arithmetic operators and CAST. `sql-functions/vs-expression-translator-greatest-least` covers `GREATEST` and `LEAST`, and `sql-functions/vs-expression-translator-concat` covers the `CONCAT` NULL rendering.

## Background

* One recursive walker serves two SQL parsers. The DataFusion entry points (`ScanTyping::render_expression`, `ScanTyping::render_filter`) feed DataFusion's SQL frontend inside the scan UDF, and the Exasol entry points (`render_expression_exasol`, `ScanTyping::exasol_fragment`) feed wrapper SQL that Exasol parses.
* In the DataFusion dialect most Exasol function names lower-case to the DataFusion function of the same name. The aliases are `SIGN`→`signum`, `LENGTH`→`character_length`, `MOD`→`%`, `INSTR`/`LOCATE`→`strpos` with reordered operands, `UNICODE`→`ascii`, `UNICODECHR`→`chr`, `NULLIFZERO`→`nullif(x,0)`, and `ZEROIFNULL`→`coalesce(x,0)`.
* Exasol has no function of an aliased name and rejects `%`, so in the Exasol dialect a scalar function renders verbatim, with its original name, argument order, and argument count.
* The crate declares every translated `function_scalar` name once, with its form in each dialect (`sql-comprehension/vs-expression-translator`). A name without a declaration is not translated.
* Constructs outside the verbatim rule have their own rendering: `ADD`, `SUB`, `MULT`, and `NEG` (`sql-comprehension/vs-expression-translator-scalar-ops`), `FLOAT_DIV` (`sql-comprehension/vs-expression-translator-float-div`), `CONCAT` (`sql-functions/vs-expression-translator-concat`), `CAST` (`sql-comprehension/vs-expression-translator-cast`), and the `function_scalar` named `CASE`, whose interleaved arguments render as `CASE WHEN … THEN … END` in both dialects.

## Scenarios

### Scenario: Math scalar functions translate to DataFusion math calls

* *GIVEN* a VS expression node of type `function_scalar` whose `name` is one of the supported Exasol math functions: `ABS`, `ROUND`, `FLOOR`, `CEIL`, `SQRT`, `POWER`, `EXP`, `LN`, `LOG`, `SIGN`, `TRUNC`, `SIN`, `COS`, `TAN`, `ASIN`, `ACOS`, `ATAN`, `ATAN2`, `SINH`, `COSH`, `TANH`, `COT`, `DEGREES`, or `RADIANS`
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL render the node as the corresponding DataFusion SQL function applied to its rendered arguments in order, using these name mappings: `SIGN`→`signum`, and all other listed names lower-cased to their identically-named DataFusion function
* *AND* each argument SHALL be rendered recursively by the translator
* *AND* a call of `LN`, `LOG`, `POWER`, `ASIN`, `ACOS`, or `COT` SHALL render wrapped as `vs_checked_finite(<call>, '<NAME>')`, per `pushdown-types/pushdown-planning-scan-double-nan`
* *AND* a node whose argument count does not match the function arity SHALL return an error

### Scenario: TRUNC and ROUND run in the scan only over numbers

* *GIVEN* a `TRUNC` or `ROUND` call with an argument that is not a number in the typed scan pass, such as a DATE or TIMESTAMP source, or the format of the two-argument form
* *WHEN* the DataFusion dialect renders the node
* *THEN* it SHALL decline the node, so Exasol computes the call
* *AND* a query applying `TRUNC(x)` or `ROUND(x)` to a DATE or a TIMESTAMP in the select list, `WHERE`, `GROUP BY`, or `MIN` SHALL match native Exasol

### Scenario: Math scalar functions render verbatim in the Exasol dialect

* *GIVEN* a VS expression node of type `function_scalar` named with one of the math functions listed in the preceding scenario
* *WHEN* `render_expression_exasol` processes the node
* *THEN* the translator SHALL return `<NAME>(<arg1_sql>[, <arg2_sql>])` using the function's own uppercased Exasol name and its arguments in the order received, each rendered recursively in the Exasol dialect
* *AND* `SIGN` in particular MUST render as `SIGN(<arg_sql>)` and MUST NOT render as `signum(...)`, which Exasol rejects with `function or script SIGNUM not found` (SQL code 42000) when the fragment reaches an Exasol-parsed wrapper
* *AND* the DataFusion-dialect rendering of every listed name MUST remain byte-identical to the preceding scenario
* *AND* the Exasol dialect SHALL NOT impose its own arity check, because Exasol's compiler emitted a call its own engine accepts, the same rule the string-function family already follows for Exasol's three-argument `INSTR`

### Scenario: FLOOR and CEIL over a DECIMAL return native values

* *GIVEN* a DECIMAL column with a scale above 0 that holds positive and negative values, values one cent from an integer, and both bounds of its precision
* *WHEN* a query projects `FLOOR` or `CEIL` of the column, or filters on either
* *THEN* the query SHALL return the values and rows native Exasol returns

### Scenario: MOD translates to the modulo operator

* *GIVEN* a VS expression node of type `function_scalar` named `MOD` with two arguments
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL return `(<left> % <right>)`, because DataFusion exposes modulo as the `%` operator rather than a `mod()` function
* *AND* both operands SHALL be rendered recursively
* *AND* a `MOD` over a DOUBLE operand SHALL render wrapped as `vs_checked_finite((<left> % <right>), 'MOD')`, per `pushdown-types/pushdown-planning-scan-double-nan`
* *AND* `render_expression_exasol` SHALL return `MOD(<left>, <right>)` instead, because Exasol's parser rejects `%`
* *AND* a node whose argument count is not exactly two SHALL return an error in the DataFusion dialect

### Scenario: String scalar functions translate to DataFusion string calls

* *GIVEN* a `function_scalar` node named `CONCAT`, `LENGTH`, `LOWER`, `UPPER`, `SUBSTR`, `TRIM`, `LTRIM`, `RTRIM`, `REPLACE`, `REPEAT`, `REVERSE`, `LPAD`, `RPAD`, `ASCII`, `CHR`, `INITCAP`, `LEFT`, `RIGHT`, `TRANSLATE`, `INSTR`, `LOCATE`, `OCTET_LENGTH`, `UNICODE`, or `UNICODECHR`
* *WHEN* the adapter renders the node for the scan
* *THEN* the scan SQL SHALL call the DataFusion function of the same lower-cased name over the rendered arguments in order, except `LENGTH`→`character_length`, `INSTR`/`LOCATE`→`strpos` (string first, then substring), `UNICODE`→`ascii`, and `UNICODECHR`→`chr`, and except the `SUBSTR` start, which follows the scenario "A SUBSTR start of zero or below follows Exasol's rules"
* *AND* a call that returns text SHALL be wrapped as `nullif(<call>, '')`, per `pushdown-types/pushdown-planning-scan-empty-string`
* *AND* an `INSTR` or `LOCATE` node with more than two arguments SHALL decline, because `strpos` takes no start position or occurrence
* *AND* `CONCAT` SHALL follow `sql-functions/vs-expression-translator-concat`, and `REPLACE` and a call with a NULL argument SHALL follow `pushdown-types/pushdown-planning-scan-empty-string`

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

### Scenario: String scalar functions render verbatim in the Exasol dialect

* *GIVEN* a VS expression node of type `function_scalar` named with one of the string functions listed in the preceding scenario, `CONCAT` excepted
* *WHEN* `render_expression_exasol` processes the node
* *THEN* the translator SHALL return `<NAME>(<args_sql>)` using the function's own uppercased Exasol name and its arguments in the order received, with no name mapping and no operand reordering
* *AND* `INSTR` and `LOCATE` in particular MUST keep Exasol's own argument order and MUST NOT render as `strpos(...)`, which Exasol rejects with `function or script STRPOS not found` (SQL code 42000)
* *AND* an `INSTR` or `LOCATE` node carrying Exasol's optional start-position or occurrence argument SHALL render with that argument forwarded unchanged, because Exasol's native function accepts it
* *AND* the DataFusion-dialect rendering of every listed name MUST remain byte-identical to the preceding scenario

### Scenario: CASE expression translates to SQL CASE WHEN

* *GIVEN* a VS expression node of type `function_scalar_case` (the Exasol node type for both simple and searched CASE, including the expansion of `NULLIF(...)`) carrying `arguments` (the WHEN test conditions) and `results` (the THEN values, with the optional ELSE as the last element when `results` has one more entry than `arguments`)
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL return a `CASE WHEN <cond1> THEN <res1> [WHEN <condN> THEN <resN>]... [ELSE <else>] END` expression with each condition and result rendered recursively
* *AND* a `function_scalar_case` node with no WHEN branch SHALL return an error

### Scenario: NULLIFZERO and ZEROIFNULL translate to NULLIF and COALESCE

* *GIVEN* a VS expression node of type `function_scalar` named `NULLIFZERO` or `ZEROIFNULL` with a single argument
* *WHEN* `render_expression` processes the node
* *THEN* `NULLIFZERO` SHALL render as `nullif(<arg>, 0)`
* *AND* `ZEROIFNULL` SHALL render as `coalesce(<arg>, 0)`
* *AND* `render_expression_exasol` SHALL render `NULLIFZERO(<arg>)` / `ZEROIFNULL(<arg>)` verbatim, because both are native Exasol functions and the rewrite exists only to reach a DataFusion equivalent

### Scenario: NULLIF translates to the DataFusion nullif call

* *GIVEN* a VS expression node of type `function_scalar` named `NULLIF` with two arguments, distinct from the `function_scalar_case` node type that carries Exasol's own expansion of `NULLIF(...)` and whose rendering the CASE scenario above specifies
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL return `nullif(<a>, <b>)` over the recursively rendered arguments
* *AND* `render_expression_exasol` SHALL return `NULLIF(<a>, <b>)` under the same verbatim rule as the other Exasol scalar functions, because `NULLIF` is a native Exasol function and the lower-cased call is a DataFusion form
* *AND* an argument count other than two SHALL return an error in the DataFusion dialect
* *AND* the Exasol dialect SHALL NOT impose that arity check, for the reason given in the math-function scenario above: Exasol's compiler emitted a call its own engine accepts

### Scenario: Regexp scalar functions are deliberately not translated

* *GIVEN* a VS expression node of type `function_scalar` named `REGEXP_LIKE`, `REGEXP_REPLACE`, `REGEXP_SUBSTR`, `REGEXP_INSTR`, or `REGEXP_COUNT`
* *WHEN* the adapter parses a pushdown request that carries the node
* *THEN* the adapter SHALL fail the request as `sql-comprehension/vs-expression-translator` states for a function call the adapter does not translate
* *AND* the adapter SHALL NOT advertise `FN_PRED_REGEXP_LIKE`, `FN_REGEXP_REPLACE`, `FN_REGEXP_SUBSTR`, `FN_REGEXP_INSTR`, or `FN_REGEXP_COUNT`, so Exasol evaluates each of them

### Scenario: TRUNC and ROUND run in the scan only with a whole-number literal digit count

* *GIVEN* a `TRUNC` or `ROUND` call over a DECIMAL or DOUBLE value, as Exasol sends it after it folds constants
* *WHEN* the DataFusion dialect renders the node
* *THEN* it SHALL render the call when the digit count is omitted or is an exact-numeric literal that is a whole number from -36 to 36, such as `ROUND(n, 2)` or `TRUNC(n, -2)`
* *AND* it SHALL decline the node for any other digit count, such as a column, `CAST(i AS INTEGER)`, the `1.5` of `ROUND(x, 1.5)` over a DOUBLE `x`, or the `400` of `ROUND(x, 400)`, which fails over a DOUBLE in native Exasol, so Exasol computes the call
* *AND* a query applying `TRUNC(x, i)` or `ROUND(x, i)` in the select list, `WHERE`, `GROUP BY`, or an aggregate argument SHALL match native Exasol, with `i` a DECIMAL column or that column cast to `INTEGER`

### Scenario: TRUNC, ROUND, FLOOR, and CEIL over an integer compute exactly in the scan

* *GIVEN* a `TRUNC`, `ROUND`, `FLOOR`, or `CEIL` call that the scan computes, whose first argument the typed pass derives as an integer, such as `TRUNC(order_id)` over a BIGINT or `ROUND(cnt, -1)` over an INT
* *WHEN* the DataFusion dialect renders the node
* *THEN* it SHALL cast the first argument to a DECIMAL of the argument's precision and scale 0, or of precision 36 when the typed pass does not derive the precision
* *AND* the typed pass SHALL derive the result as an integer, as native Exasol does
* *AND* a query using the call in the select list, `WHERE`, `GROUP BY`, or an aggregate argument SHALL match native Exasol, so `TRUNC(1796502611123456789)` keeps every digit and `ROUND(2147483647, -1)` over an INT is `2147483650`
