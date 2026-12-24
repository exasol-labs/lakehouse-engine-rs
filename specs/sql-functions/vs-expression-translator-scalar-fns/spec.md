# Feature: VS Expression Translator, Scalar Functions

Extends the VS expression translator (`sql-comprehension/vs-expression-translator`) with named scalar function translation, and owns the rules every scalar function shares: the walker, the verbatim rule, and the function table with its overloads. It covers CASE expressions and the NULLIF and COALESCE shorthands. `sql-functions/vs-expression-translator-math-fns` covers the math functions and the modulo operator, and `sql-functions/vs-expression-translator-string-fns` the string functions. `vs-expression-translator-scalar-ops` covers the arithmetic operators and CAST. `sql-functions/vs-expression-translator-greatest-least` covers `GREATEST` and `LEAST`, and `sql-functions/vs-expression-translator-concat` covers the `CONCAT` NULL rendering.

## Background

* One recursive walker serves two SQL parsers. The DataFusion entry points (`ScanTyping::render_expression`, `ScanTyping::render_filter`) feed DataFusion's SQL frontend inside the scan UDF, and the Exasol entry points (`render_expression_exasol`, `ScanTyping::exasol_fragment`) feed wrapper SQL that Exasol parses.
* In the DataFusion dialect most Exasol function names lower-case to the DataFusion function of the same name. The aliases are `SIGN`→`signum`, `LENGTH`→`character_length`, `MOD`→`%`, `INSTR`/`LOCATE`→`strpos` with reordered operands, `UNICODE`→`ascii`, `UNICODECHR`→`chr`, `NULLIFZERO`→`nullif(x,0)`, and `ZEROIFNULL`→`coalesce(x,0)`.
* Exasol has no function of an aliased name and rejects `%`, so in the Exasol dialect a scalar function renders verbatim, with its original name, argument order, and argument count.
* The crate declares every translated `function_scalar` name once, with its form in each dialect (`sql-comprehension/vs-expression-translator`). A name without a declaration is not translated.
* Constructs outside the verbatim rule have their own rendering: `ADD`, `SUB`, `MULT`, and `NEG` (`sql-comprehension/vs-expression-translator-scalar-ops`), `FLOAT_DIV` (`sql-comprehension/vs-expression-translator-float-div`), `CONCAT` (`sql-functions/vs-expression-translator-concat`), `CAST` (`sql-comprehension/vs-expression-translator-cast`), and the `function_scalar` named `CASE`, whose interleaved arguments render as `CASE WHEN … THEN … END` in both dialects.

## Scenarios

### Scenario: CASE expression translates to SQL CASE WHEN

* *GIVEN* a VS expression node of type `function_scalar_case` (the Exasol node type for both simple and searched CASE, including the expansion of `NULLIF(...)`) carrying `arguments` (the WHEN test conditions) and `results` (the THEN values, with the optional ELSE as the last element when `results` has one more entry than `arguments`)
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL return a `CASE WHEN <cond1> THEN <res1> [WHEN <condN> THEN <resN>]... [ELSE <else>] END` expression with each condition and result rendered recursively
* *AND* the scan SHALL render a simple CASE's basis and `WHEN` values that the typed pass derives as a DOUBLE or a number of unproven type as `(<value> + 0)`, which turns -0.0 into 0, because DataFusion's simple CASE compares -0.0 and 0 apart where Exasol matches them: `CASE ROUND(x) WHEN 0 THEN 1 ELSE 2 END` is 1 at `x = -0.4`
* *AND* each operand SHALL render once, so the scan SQL of nested calls grows with their depth, not exponentially
* *AND* a `function_scalar_case` node with no WHEN branch SHALL return an error

### Scenario: NULLIFZERO and ZEROIFNULL translate to NULLIF and COALESCE

* *GIVEN* a VS expression node of type `function_scalar` named `NULLIFZERO` or `ZEROIFNULL` with a single argument
* *WHEN* `render_expression` processes the node
* *THEN* `NULLIFZERO` SHALL render as `nullif(<arg>, 0)`, with an argument that the typed pass derives as a DOUBLE or a number of unproven type rendered as `(<arg> + 0)`, for the -0.0 reason the CASE scenario above states: `NULLIFZERO(ROUND(x))` is NULL at `x = -0.4`
* *AND* `ZEROIFNULL` SHALL render as `coalesce(<arg>, 0)`
* *AND* `render_expression_exasol` SHALL render `NULLIFZERO(<arg>)` / `ZEROIFNULL(<arg>)` verbatim, because both are native Exasol functions and the rewrite exists only to reach a DataFusion equivalent

### Scenario: NULLIF translates to the DataFusion nullif call

* *GIVEN* a VS expression node of type `function_scalar` named `NULLIF` with two arguments, distinct from the `function_scalar_case` node type that carries Exasol's own expansion of `NULLIF(...)` and whose rendering the CASE scenario above specifies
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL return `nullif(<a>, <b>)` over the recursively rendered arguments, each rendered as `(<arg> + 0)` where the typed pass derives their common type as a DOUBLE or a number of unproven type, for the -0.0 reason the CASE scenario above states
* *AND* `render_expression_exasol` SHALL return `NULLIF(<a>, <b>)` under the same verbatim rule as the other Exasol scalar functions, because `NULLIF` is a native Exasol function and the lower-cased call is a DataFusion form
* *AND* an argument count other than two SHALL return an error in the DataFusion dialect
* *AND* the Exasol dialect SHALL NOT impose that arity check, for the reason given in the math-function scenario above: Exasol's compiler emitted a call its own engine accepts

### Scenario: Regexp scalar functions are deliberately not translated

* *GIVEN* a VS expression node of type `function_scalar` named `REGEXP_LIKE`, `REGEXP_REPLACE`, `REGEXP_SUBSTR`, `REGEXP_INSTR`, or `REGEXP_COUNT`
* *WHEN* the adapter parses a pushdown request that carries the node
* *THEN* the adapter SHALL fail the request as `sql-comprehension/vs-expression-translator` states for a function call the adapter does not translate
* *AND* the adapter SHALL NOT advertise `FN_PRED_REGEXP_LIKE`, `FN_REGEXP_REPLACE`, `FN_REGEXP_SUBSTR`, `FN_REGEXP_INSTR`, or `FN_REGEXP_COUNT`, so Exasol evaluates each of them

### Scenario: A scalar call over argument types its function does not take runs in Exasol

* *GIVEN* a pushed call of a function whose scan computation depends on its argument types, such as `ABS`, `SQRT`, `TRUNC`, `ROUND`, `MOD`, `DIV`, `DATE_TRUNC`, `ADD_DAYS`, or an arithmetic operator
* *AND* the typed pass derives argument types that none of the function's declared argument type lists takes, such as `ABS(flag)` over a BOOLEAN column `flag`, `SQRT(d)` over a DATE column `d`, or an argument whose type the pass does not derive
* *WHEN* the adapter plans the request
* *THEN* the scan SHALL NOT compute the call, and the path's fallback SHALL compute it in Exasol SQL
* *AND* the query SHALL return the values, the rows, or the error native Exasol returns, in the select list, `WHERE`, `GROUP BY`, and an aggregate argument
* *AND* a call whose argument types a declared list takes SHALL take the result type that list declares, and SHALL run in the scan only when the list declares a scan form and that form's checks accept the call's argument values, such as a whole-number literal digit count from -36 to 36 in `ROUND(n, 2)`
* *AND* a matching list that names the reason Exasol computes the call, or a form check that rejects an argument value, such as the column digit count in `ROUND(n, i)` or the divisor 25 in `i / 25`, SHALL make Exasol compute the call
* *AND* an untyped NULL argument SHALL match the integer argument type list each numeric function declares first, because Exasol types it `DECIMAL(1,0)` in arithmetic (`ABS(NULL)` is `DECIMAL(1,0)`, `NULL + 1` is `DECIMAL(2,0)`), and its exact result precision SHALL stay underived, so the call's result is an integer kind
* *AND* a call that Exasol rejects before pushdown, such as `TRUNC(NULL)` (`Trunc with wrong type`), SHALL fail in Exasol without reaching the adapter, so no overload refuses it
