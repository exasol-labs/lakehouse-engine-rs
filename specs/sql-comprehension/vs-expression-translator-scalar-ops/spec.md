# Feature: VS Expression Translator, Scalar Operations

Extends the VS expression translator (`sql-comprehension/vs-expression-translator`) with arithmetic operators and the safe entry points. CAST targets are in `sql-comprehension/vs-expression-translator-cast`, named scalar functions in `sql-functions/vs-expression-translator-scalar-fns`, date/time functions in `sql-date-functions/vs-expression-translator-date-fns`, and floating-point division (`FLOAT_DIV`) in `sql-comprehension/vs-expression-translator-float-div`.

## Background

* Exasol sends `+`, `-`, `*`, `/`, and unary `-` as the `function_scalar` nodes `ADD`, `SUB`, `MULT`, `FLOAT_DIV`, and `NEG`, and its integer division function as `DIV`.
* The scan computes a pushed expression as DataFusion SQL, and a wrapper computes it as Exasol SQL.
* An expression the scan does not compute takes the path's fallback, which computes it in Exasol (`pushdown-types/pushdown-planning-scan-text-conversion`).
* The crate is a pure, stateless translator. It reads column types only through the lookup its caller passes.

## Scenarios

### Scenario: Arithmetic operators translate to binary SQL expressions

* *GIVEN* a pushed `ADD`, `SUB`, `MULT`, or `NEG` node over operands the adapter renders, such as `L_EXTENDEDPRICE * L_DISCOUNT`
* *WHEN* the adapter renders it for the scan or for an Exasol wrapper
* *THEN* it SHALL render `(<left> + <right>)`, `(<left> - <right>)`, `(<left> * <right>)`, or `(-<operand>)` for the wrapper, and the same shape for the scan with each operand cast to its Exasol type as `scan-types/scan-numeric-typing` states
* *AND* for the scan, a left operand that is an `ADD` or `SUB` under an `ADD` or `SUB`, or a `MULT` under a `MULT`, and that renders with no CAST or function call around it, SHALL render without its own parentheses, and such a DOUBLE operand SHALL stay uncast as `scan-types/scan-numeric-typing` states, so a DOUBLE chain `d + d + d` renders as `(<d> + <d> + <d>)`, each `<d>` the leaf cast to DOUBLE, and a DOUBLE chain of n terms adds no nesting per term
* *AND* an exact-integer left operand SHALL keep its CAST to the `DECIMAL(p,0)` the typed pass derives while `p` is at most 36, and render without it beyond, where the pass derives an integer of unknown precision, so an integer chain nests only over the steps that raise its precision to 36 and adds no nesting per term after them
* *AND* a right operand, and a left operand of another operator, SHALL keep its own rendering, so `a - (b - c)` keeps the parentheses of `(b - c)`
* *AND* the scan SHALL compute the node only over operands that the typed pass derives as numbers, or as a DATE or TIMESTAMP and a day count, or as a DATE minus a DATE, and an operand whose type the pass does not derive SHALL make Exasol compute it, as "A scalar call over argument types its function does not take runs in Exasol" in `sql-functions/vs-expression-translator-scalar-fns` states
* *AND* the typed pass SHALL derive an `ADD`, `SUB`, `MULT`, or `NEG` over exact integer operands as the `DECIMAL(p,0)` native Exasol gives it, such as `DECIMAL(11,0)` for `a - b` over two INT columns, while `p` is at most 36, and as an integer of unknown precision beyond
* *AND* an `ADD` or `SUB` with a DATE or TIMESTAMP operand SHALL render for the scan as `sql-date-functions/vs-expression-translator-date-arithmetic` states, and one with a BOOLEAN operand as "Addition and subtraction over a BOOLEAN run in Exasol" states
* *AND* the scan SHALL render a `MULT` over a DOUBLE operand wrapped as `vs_checked_finite((<left> * <right>), 'MULT')`, per `pushdown-types/pushdown-planning-scan-double-nan`, and a chain of such `MULT` nodes, each the left operand of the next, SHALL render one `vs_checked_finite((<a> * <b> * <c>), 'MULT')` around the whole chain, as `pushdown-types/pushdown-planning-scan-double-nan` states
* *AND* unary negation SHALL compose inside an aggregate argument, such as `SUM(-<operand>)`

### Scenario: Unsupported node type returns an error

* *GIVEN* a VS expression node with a `type` value not handled by the translator
* *WHEN* `render_expression` is called
* *THEN* the function SHALL return an error containing the unrecognised node type name
* *AND* the error MUST NOT contain any credential or secret-looking string from the node payload

### Scenario: The scan entry point declines an unsupported node without panicking

* *GIVEN* a VS expression node with a `type` value not handled by the translator
* *WHEN* `ScanTyping::render_expression` is called
* *THEN* the function SHALL return an error
* *AND* the function MUST NOT panic

### Scenario: A NULL filter keeps no row

* *GIVEN* a call to `ScanTyping::render_filter` with an expression that renders to `NULL`
* *WHEN* the entry point evaluates the result
* *THEN* it SHALL return `Ok("FALSE")`, because a WHERE condition that is NULL keeps no row. Exasol folds a condition such as `NULL LIKE '%b%'` or `'' LIKE '%b%'` (an empty string is NULL in Exasol) to a bare `literal_null` filter, and omitting it would return every row
* *AND* `conjoin_scan_filters` SHALL apply the same rule, and an Exasol-dialect wrapper SHALL render a `NULL` filter as a `NULL` condition, which also keeps no row, so the single-table, grouped-aggregate, and join paths all return the zero rows native Exasol returns

### Scenario: Conversion format functions TO_CHAR and TO_NUMBER are deliberately not translated

* *GIVEN* a VS expression node of type `function_scalar` named `TO_CHAR` or `TO_NUMBER`
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL return an error naming the function as unsupported
* *AND* `ScanTyping::render_expression` SHALL return an error for the same node without panicking
* *AND* the adapter SHALL omit the expression and let Exasol evaluate it, because DataFusion has no matching format model or `to_number`; a no-format string-to-number conversion remains reachable through `FN_CAST`

### Scenario: Bitwise operator functions are deliberately not translated

* *GIVEN* a VS expression node of type `function_scalar` whose `name` is one of `BIT_AND`, `BIT_OR`, `BIT_XOR`, `BIT_NOT`, `BIT_LSHIFT`, `BIT_RSHIFT`, `BIT_LROTATE`, `BIT_RROTATE`, `BIT_CHECK`, `BIT_SET`, or `BIT_TO_NUM`, the eleven bitwise operator functions Exasol names `FN_BIT_*` (the `function_scalar` name equals the capability name with `FN_` stripped)
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL return an error naming the function as unsupported, and `ScanTyping::render_expression` SHALL return an error for the same node without panicking
* *AND* for `BIT_AND`, `BIT_OR`, `BIT_XOR`, `BIT_LSHIFT`, and `BIT_RSHIFT`, which map to DataFusion's `&`, `|`, `#`, `<<`, and `>>` operators, the translator MUST NOT render them and the adapter SHALL let Exasol evaluate the function, because Exasol defines them over unsigned 64-bit integers (`0`–`18446744073709551615`, result `DECIMAL(20,0)`) while DataFusion's operators act on the operand's signed Arrow integer type (Iceberg carries only signed `int`/`long`, no unsigned primitive), a bit-63-set result reads as a large positive value in Exasol but negative under signed `Int64`, `BIT_RSHIFT`'s signed `>>` is arithmetic (sign-extending) versus Exasol's logical (zero-fill), and the translator cannot restrict rendering to the safe non-negative, bit-63-clear operand subset because operand values are unknown at plan time
* *AND* for `BIT_NOT`, `BIT_LROTATE`, `BIT_RROTATE`, `BIT_CHECK`, `BIT_SET`, and `BIT_TO_NUM` the translator MUST NOT render them because DataFusion provides no matching operator or scalar function: its SQL planner (`parse_sql_unary_op`) supports only logical `NOT`, unary `+`, and unary `-`, rejecting unary `~` with `not_impl_err`, and `datafusion-functions` registers no bit-rotate, bit-test, bit-set, or bits-to-number scalar function (its only `bit`-named function is the string `bit_length`, out of scope here)

### Scenario: Integer division over integer operands runs in the scan

* *GIVEN* a pushed `DIV(<left>, <right>)` whose operands are each an integer (`DECIMAL(p,0)`) or NULL, such as `DIV(qty - 7, 2)` over an integer column `qty`
* *WHEN* the adapter plans the request
* *THEN* the scan SHALL compute the `DIV` in a select item, filter, or GROUP BY key, and its pushdown SQL SHALL call `vs_checked_int_div(<left>, <right>)`, unless another part of the enclosing expression sends it to the fallback
* *AND* the quotient SHALL equal native Exasol's, which truncates toward zero: `DIV(-7, 2)` and `DIV(7, -2)` are `-3`, and `DIV(-7, -2)` is `3`
* *AND* the result SHALL have native Exasol's type, `DECIMAL(p,0)` with the numerator's precision p
* *AND* a NULL operand SHALL yield NULL, also over a zero divisor

### Scenario: Integer division over a decimal or DOUBLE operand runs in Exasol

* *GIVEN* a pushed `DIV(<left>, <right>)` with an operand that is not an integer, such as a DOUBLE or a DECIMAL with a scale above 0, for example `DIV(price, 2)` over a `DECIMAL(9,2)` column `price`
* *WHEN* the adapter plans the request
* *THEN* the scan SHALL NOT compute it, and the path's fallback SHALL compute it in Exasol SQL as `DIV(<left>, <right>)`
* *AND* the result SHALL equal native Exasol's in value and type

### Scenario: A pushed-down integer division by zero fails the query

* *GIVEN* a `DIV` over integer operands that the scan computes, in the select list or in a WHERE filter
* *AND* a scanned row whose divisor is zero and whose numerator is not NULL, zero included
* *WHEN* the scan evaluates that row
* *THEN* the query SHALL fail with a message that names a division by zero, as native Exasol fails with `data exception - division by zero`
* *AND* the message SHALL NOT carry the storage-read framing `scan failed: assigned data could not be read`

### Scenario: Addition and subtraction over a BOOLEAN run in Exasol

* *GIVEN* a pushed `ADD` or `SUB` node with a BOOLEAN operand and no DATE or TIMESTAMP operand, such as `flag + 1` or `qty - flag`
* *WHEN* the adapter plans the request
* *THEN* the scan SHALL NOT compute it, and the path's fallback SHALL compute it in Exasol SQL
* *AND* the query SHALL return the rows or the error native Exasol returns
