# Feature: VS Expression Translator, Math Functions

Translates Exasol's math scalar functions and the modulo operator in both dialects: `ABS`, `ROUND`, `TRUNC`, `FLOOR`, `CEIL`, `MOD`, `SQRT`, `POWER`, `EXP`, `LN`, `LOG`, `SIGN`, trigonometry, `DEGREES`, and `RADIANS`. `sql-functions/vs-expression-translator-scalar-fns` owns the walker, the verbatim rule, and the function table these rules use.

## Background

* The shared rules of `sql-functions/vs-expression-translator-scalar-fns` apply: one walker for both dialects, the verbatim rendering in the Exasol dialect, and one declaration per function name with its overloads.
* In the DataFusion dialect a math function lower-cases to the DataFusion function of the same name, except `SIGN`→`signum` and `MOD`→`%`.
* `scan-types/scan-numeric-typing` owns the Exasol type each numeric argument computes in.

## Scenarios

### Scenario: Math scalar functions translate to DataFusion math calls

* *GIVEN* a VS expression node of type `function_scalar` whose `name` is one of the supported Exasol math functions: `ABS`, `ROUND`, `FLOOR`, `CEIL`, `SQRT`, `POWER`, `EXP`, `LN`, `LOG`, `SIGN`, `TRUNC`, `SIN`, `COS`, `TAN`, `ASIN`, `ACOS`, `ATAN`, `ATAN2`, `SINH`, `COSH`, `TANH`, `COT`, `DEGREES`, or `RADIANS`
* *AND* the typed pass derives every argument as a number
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL render the node as the corresponding DataFusion SQL function applied to its rendered arguments in order, using these name mappings: `SIGN`→`signum`, and all other listed names lower-cased to their identically-named DataFusion function
* *AND* each argument SHALL be rendered recursively by the translator, and cast to its Exasol type as `scan-types/scan-numeric-typing` states
* *AND* a call of `LN`, `LOG`, `POWER`, `ASIN`, `ACOS`, or `COT` SHALL render wrapped as `vs_checked_finite(<call>, '<NAME>')`, per `pushdown-types/pushdown-planning-scan-double-nan`
* *AND* `SIGN` SHALL render as `CAST(signum(<a>) AS DECIMAL(1,0))` and take the type `DECIMAL(1,0)`, as Exasol types it, because `signum` keeps a DOUBLE argument's type: `9007199254740993 + SIGN(f)` with `f = -2.5` is `9007199254740992`, which a DOUBLE sum rounds to `9007199254740991`
* *AND* a node whose argument count does not match the function arity SHALL return an error

### Scenario: Math scalar functions render verbatim in the Exasol dialect

* *GIVEN* a VS expression node of type `function_scalar` named with one of the math functions listed in the preceding scenario
* *WHEN* `render_expression_exasol` processes the node
* *THEN* the translator SHALL return `<NAME>(<arg1_sql>[, <arg2_sql>])` using the function's own uppercased Exasol name and its arguments in the order received, each rendered recursively in the Exasol dialect
* *AND* `SIGN` in particular MUST render as `SIGN(<arg_sql>)` and MUST NOT render as `signum(...)`, which Exasol rejects with `function or script SIGNUM not found` (SQL code 42000) when the fragment reaches an Exasol-parsed wrapper
* *AND* the DataFusion-dialect rendering of every listed name MUST remain byte-identical to the preceding scenario
* *AND* the Exasol dialect SHALL NOT impose its own arity check, because Exasol's compiler emitted a call its own engine accepts, the same rule the string-function family already follows for Exasol's three-argument `INSTR`

### Scenario: TRUNC and ROUND run in the scan only over numbers

* *GIVEN* a `TRUNC` or `ROUND` call with an argument that is not a number in the typed scan pass, such as a DATE or TIMESTAMP source, or the format of the two-argument form
* *WHEN* the DataFusion dialect renders the node
* *THEN* it SHALL decline the node, so Exasol computes the call
* *AND* a query applying `TRUNC(x)` or `ROUND(x)` to a DATE or a TIMESTAMP in the select list, `WHERE`, `GROUP BY`, or `MIN` SHALL match native Exasol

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
