# Feature: VS Expression Translator, Date-Difference Functions

Extends the VS expression translator (`sql-comprehension/vs-expression-translator`) with the Exasol date-difference (`*_BETWEEN`) functions. It also lists the date-arithmetic functions that have no faithful DataFusion rendering and fall through to Exasol.

## Background

* `sql-date-functions/vs-expression-translator-date-fns` covers the field-shortcut date functions, `EXTRACT`, `DATE_TRUNC`, `TO_DATE`/`TO_TIMESTAMP` and `WEEK`. `sql-date-functions/vs-expression-translator-date-add-fns` covers `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, and `ADD_MINUTES`. All three features share the Exasol-dialect verbatim rule and the `SCALAR_FUNCTIONS` declaration table described in `sql-comprehension/vs-expression-translator`.
* The adapter translates only functions whose DataFusion rendering executes and matches Exasol. `DAYS_BETWEEN` renders as `DATE − DATE`, which yields an `Int64` day count. `HOURS_BETWEEN`, `MINUTES_BETWEEN` and `SECONDS_BETWEEN` render from the exact integer difference of their two arguments.
* A unit holds a count of fractional-second digits: seconds hold 0 digits, milliseconds 1 to 3, microseconds 4 to 6, and nanoseconds 7 to 9.
* The typed pass derives two numbers for each argument: its declared precision and the fractional digits its values hold (`pushdown-types/pushdown-planning-date-types`). A DATE has 0 of each. A `TIMESTAMP(p)` has the declared precision p, and its values hold p digits or fewer: a `TO_TIMESTAMP` over a format without `FF`, which Exasol 2025 declares as `TIMESTAMP(9)`, holds 0. The digits the typed pass derives never exceed the declared precision.
* Exasol 8 types every TIMESTAMP as `TIMESTAMP(3)` and cuts the digits beyond the millisecond. A microsecond source column therefore has the declared precision 3 on an Exasol 8 virtual table, while its Arrow values still carry 6 digits.
* An `Int64` count of nanoseconds overflows when two values lie more than 292 years apart.
* An Arrow nanosecond timestamp spans 1677-09-21 to 2262-04-11. A microsecond or coarser one spans Exasol's whole range of 0001-01-01 to 9999-12-31.
* The scan declares each computed output column with the type Exasol states in `selectListDataTypes` and casts the computed value to it (`datafusion-scan/scan-execution-value-conversion`). Exasol 2026.2 returns `SECONDS_BETWEEN` as `DECIMAL(12+p, p)`, where p is the larger declared precision of its two arguments, and `HOURS_BETWEEN` and `MINUTES_BETWEEN` as `DOUBLE`. Exasol 2025 returns `SECONDS_BETWEEN` of two `TIMESTAMP(9)` values as `DECIMAL(21,9)`.
* A declined expression takes its path's fallback (`pushdown-types/pushdown-planning-scan-text-conversion`), so Exasol computes it.
* The untranslated date functions diverge from DataFusion: `ADD_YEARS` and `ADD_MONTHS` move a month-end date to the target month's end (`ADD_YEARS(DATE '2001-02-28', 3)` is `2004-02-29`) where Arrow keeps the day of month, `ADD_SECONDS` has no established fractional-count parity, `MONTHS_BETWEEN` and `YEARS_BETWEEN` return Oracle-style fractions, `DAYOFWEEK` follows `NLS_FIRST_DAY_OF_WEEK`, `CONVERT_TZ` follows `TIME_ZONE_BEHAVIOR`, `POSIX_TIME` has no rendering, and `LAST_DAY` is not an Exasol function.

## Scenarios

### Scenario: DAYS_BETWEEN translates to a whole-day date difference

* *GIVEN* a VS expression node of type `function_scalar` named `DAYS_BETWEEN` with two datetime arguments
* *WHEN* `render_expression` processes the node
* *THEN* the translator SHALL render the first argument's date minus the second argument's date as a whole-day count (canonical form `(CAST(<arg1_sql> AS DATE) - CAST(<arg2_sql> AS DATE))`), using only the date part of a timestamp argument, matching Exasol
* *AND* the result SHALL be negative when the first argument is earlier than the second, matching Exasol's `DAYS_BETWEEN(timestamp1, timestamp2)` sign convention (first minus second)
* *AND* `render_expression_exasol` SHALL return `DAYS_BETWEEN(<arg1_sql>, <arg2_sql>)`, so the sign convention and the date-part-only rule come from Exasol itself rather than from the `DATE − DATE` rewrite
* *AND* the adapter SHALL advertise `FN_DAYS_BETWEEN`, because this rendering matches Exasol's own `DAYS_BETWEEN`

### Scenario: Date-difference functions render verbatim in the Exasol dialect

* *GIVEN* a VS expression node of type `function_scalar` named `HOURS_BETWEEN`, `MINUTES_BETWEEN`, or `SECONDS_BETWEEN` with two timestamp arguments
* *WHEN* `render_expression_exasol` processes the node
* *THEN* the translator SHALL return `<NAME>(<arg1_sql>, <arg2_sql>)` using the function's own uppercased Exasol name, with both arguments rendered recursively in the Exasol dialect and argument order preserved
* *AND* the rendered fragment MUST NOT contain `date_part` and MUST NOT contain the `/ 3600` or `/ 60` unit divisor, because Exasol's own function already returns the requested unit
* *AND* the DataFusion-dialect rendering of the same node MUST remain the rendering that the `HOURS_BETWEEN`, `MINUTES_BETWEEN`, and `SECONDS_BETWEEN` scenarios above require, so the exact-difference path the node-local scan depends on is unchanged

### Scenario: Unsupported date functions fall through as unsupported nodes

* *GIVEN* a VS expression node of type `function_scalar` named with a date-function name that no feature translates: `ADD_YEARS`, `ADD_SECONDS`, `ADD_MONTHS`, `MONTHS_BETWEEN`, `YEARS_BETWEEN`, `DAYOFWEEK`, `CONVERT_TZ`, `POSIX_TIME`, or `LAST_DAY`
* *WHEN* the adapter parses a pushdown request that carries the node
* *THEN* the adapter SHALL fail the request with an error naming the unsupported function
* *AND* Exasol SHALL evaluate the function itself, because each named function diverges from its DataFusion equivalent (see Background)
* *AND* the capabilities `FN_ADD_YEARS`, `FN_ADD_SECONDS`, `FN_ADD_MONTHS`, `FN_MONTHS_BETWEEN`, `FN_YEARS_BETWEEN`, `FN_DAYOFWEEK`, and `FN_CONVERT_TZ` MUST NOT be advertised, and no `FN_LAST_DAY` capability SHALL exist to advertise, because Exasol has no `LAST_DAY` function (`function or script LAST_DAY not found`, SQL code 42000) and its `ScalarFunctionCapability` enum has no `LAST_DAY` member
* *AND* the Exasol-dialect verbatim rule SHALL cover none of these names, because the adapter advertises one capability set for both dialects, and a name advertised for the Exasol wrapper would also be pushed at the DataFusion scan

### Scenario: HOURS_BETWEEN and MINUTES_BETWEEN divide the exact difference by the scale, then by the unit

* *GIVEN* a VS expression node of type `function_scalar` named `HOURS_BETWEEN` or `MINUTES_BETWEEN` whose two arguments the typed pass derives as a DATE or as a TIMESTAMP with a known declared precision and known value digits
* *WHEN* `ScanTyping::render_expression` processes the node
* *THEN* the scan SHALL take the exact integer difference of the two arguments in units of 10^-s seconds, where s is the larger declared precision of the two arguments, as the scenario "A time difference counts each argument in its own unit" requires
* *AND* the scan SHALL convert that difference to `DOUBLE`, divide it by 10^s, and then divide the quotient by 3600 for `HOURS_BETWEEN` or by 60 for `MINUTES_BETWEEN`, as two `DOUBLE` divisions in that order, because native Exasol rounds after each of them, and MUST NOT divide once by 3600 × 10^s or by 60 × 10^s or compute any argument's epoch seconds as a floating-point value
* *AND* the result SHALL be the `DOUBLE` native Exasol returns for the same two values, in a select list and in a WHERE filter, negative when the first argument is earlier than the second: `HOURS_BETWEEN` over two `TIMESTAMP(6)` values 7919.001001 seconds apart SHALL return 2.199722500277778, not 2.1997225002447762, and over two `TIMESTAMP(6)` values 757382399.500001 seconds apart SHALL return 210383.99986111137, not 210383.9998611114
* *AND* the adapter SHALL advertise `FN_HOURS_BETWEEN` and `FN_MINUTES_BETWEEN`, because each rendering matches Exasol's own function

### Scenario: SECONDS_BETWEEN returns an exact decimal at the larger declared precision

* *GIVEN* a VS expression node of type `function_scalar` named `SECONDS_BETWEEN` whose two arguments the typed pass derives as a DATE or as a TIMESTAMP with a known declared precision and known value digits
* *WHEN* `ScanTyping::render_expression` processes the node
* *THEN* the scan SHALL take the exact integer difference of the two arguments in units of 10^-s seconds as `HOURS_BETWEEN` does, and return it in seconds as a `DECIMAL(12+s, s)` without converting through `DOUBLE`, because two timestamps between 0001-01-01 and 9999-12-31 lie less than 10^12 seconds apart
* *AND* s SHALL be the larger declared precision of the two arguments, from 0 to 9: two DATE values give `DECIMAL(12,0)`, a DATE and a `TIMESTAMP(6)` give `DECIMAL(18,6)`, two `TIMESTAMP(1)` values give `DECIMAL(13,1)`, and a `TIMESTAMP(7)` and a `TIMESTAMP(6)` give `DECIMAL(19,7)`
* *AND* the result SHALL be the value native Exasol returns, in a select list and in a WHERE filter that compares it with a decimal literal, negative when the first argument is earlier than the second: over two `TIMESTAMP(9)` values 0.123456789 seconds apart it SHALL be 0.123456789, not 0.123456717
* *AND* the adapter SHALL advertise `FN_SECONDS_BETWEEN`, because this rendering matches Exasol's own function

### Scenario: A time difference counts each argument in its own unit

* *GIVEN* an `HOURS_BETWEEN`, `MINUTES_BETWEEN`, or `SECONDS_BETWEEN` node whose two arguments the typed pass derives as a DATE or as a TIMESTAMP with a known declared precision and known value digits
* *WHEN* the scan computes the node over the rows of a virtual table
* *THEN* the scan SHALL cast each argument to the unit that holds the digits the typed pass derives for its values, take its integer count in that unit, rescale the count to units of 10^-s seconds, where s is the larger declared precision of the two arguments, and subtract the second rescaled count from the first without rounding or overflow
* *AND* the rescale SHALL multiply a count whose unit is coarser than 10^-s, and divide a count whose unit is finer without a remainder, because the argument's values hold no more than s digits
* *AND* the scan SHALL build each count with the same count that a comparison of a nanosecond operand with a coarser one uses (`pushdown-types/pushdown-planning-timestamp-literal-precision`)
* *AND* an argument with at most 6 fractional digits that lies outside 1677-09-21 to 2262-04-11, such as a 9999-12-31 end-of-validity marker, SHALL count in its own unit, so the query returns native Exasol's value whatever the other argument's precision and MUST NOT fail with an overflow
* *AND* two nanosecond arguments more than 292 years apart SHALL yield native Exasol's value and MUST NOT yield a wrapped `Int64` difference
* *AND* an argument that is a timestamp literal with more than 6 significant fractional digits outside 1677-09-21 to 2262-04-11, such as `TIMESTAMP '9999-12-31 00:00:00.500000001'`, SHALL make the typed pass decline the node, so Exasol computes it and the query returns native Exasol's value

### Scenario: A time difference takes its scale from the declared precisions

* *GIVEN* an `HOURS_BETWEEN`, `MINUTES_BETWEEN`, or `SECONDS_BETWEEN` node whose two arguments the typed pass derives as a DATE or as a TIMESTAMP with a known declared precision and known value digits
* *WHEN* the scan computes the node over the rows of a virtual table
* *THEN* the scale s SHALL be the larger declared precision of the two arguments, not the digits their values hold: `HOURS_BETWEEN` of a `TIMESTAMP(6)` and a `TO_TIMESTAMP` over a format without `FF`, which Exasol 2025 declares as `TIMESTAMP(9)` and whose values hold 0 digits, SHALL divide the difference by 10^9, not by 10^6
* *AND* an argument whose Arrow values carry more digits than its declared precision, such as a microsecond source column that Exasol 8 declares as `TIMESTAMP(3)`, SHALL count at its declared 3 digits, so the result equals native Exasol's over a native copy of the virtual table, on Exasol 8 and on Exasol 2025, except for a value before 1970 with digits beyond the millisecond, which the narrowing cast truncates toward 1970 where Exasol rounds down, a difference `docs/semantic-differences.md` documents

### Scenario: A time difference over an argument of unknown precision runs in Exasol

* *GIVEN* an `HOURS_BETWEEN`, `MINUTES_BETWEEN`, or `SECONDS_BETWEEN` node with an argument that the typed pass derives as neither a DATE nor a TIMESTAMP with a known declared precision, such as a `TIMESTAMP WITH LOCAL TIME ZONE` or a TIMESTAMP literal with other than 3 fractional digits on an Exasol version the adapter cannot read
* *WHEN* `ScanTyping::render_expression` processes the node
* *THEN* the typed pass SHALL decline the node with an error that names the expression
* *AND* Exasol SHALL compute the function itself through the path's fallback
