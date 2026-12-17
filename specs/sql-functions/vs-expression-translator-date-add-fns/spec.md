# Feature: VS Expression Translator, Date-Addition Functions

The scan computes Exasol's `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, and `ADD_MINUTES` over a DATE or TIMESTAMP argument, and a day count added to or subtracted from a DATE or TIMESTAMP with `+` or `-`, which over a TIMESTAMP must be whole. It returns what native Exasol returns, except for a date before 1582-10-15, where the scan follows the proleptic Gregorian calendar and Exasol the Julian calendar, and for a result over a `TIMESTAMP(7)` to `TIMESTAMP(9)` outside 1677-09-21 to 2262-04-11, which fails in the scan. Exasol computes every other form of these functions itself, and every other `+` or `-` over a DATE or TIMESTAMP except the difference of two dates.

## Background

* Exasol returns a DATE from `ADD_DAYS` and `ADD_WEEKS` over a DATE, a `TIMESTAMP(0)` from `ADD_HOURS` and `ADD_MINUTES` over a DATE, and a `TIMESTAMP(p)` from all four over a `TIMESTAMP(p)`.
* Exasol rounds a fractional count half away from zero before it adds the count, and fails a result outside its DATE and TIMESTAMP range of 0001-01-01 to 9999-12-31.
* The scan declares each computed output column with the type Exasol states in `selectListDataTypes` and casts the computed value to it (`datafusion-scan/scan-execution-value-conversion`).
* The scan holds a `TIMESTAMP(7)` to `TIMESTAMP(9)` value as an Arrow nanosecond timestamp, whose range spans 1677-09-21 00:12:43.145224192 to 2262-04-11 23:47:16.854775807. A microsecond timestamp drops its digits below a microsecond, and spans Exasol's whole range.
* A declined expression takes its path's fallback (`pushdown-types/pushdown-planning-scan-text-conversion`), so Exasol computes it.
* Exasol sends `COALESCE` and `NULLIF` as CASE expressions.
* Exasol 8 and 2025 give a CASE, `GREATEST`, or `LEAST` over only dates a DATE, and one over a `TIMESTAMP(p)` and a `TIMESTAMP(q)` a `TIMESTAMP(max(p, q))`. Over a DATE and a TIMESTAMP, Exasol 2025 gives the TIMESTAMP's type and Exasol 8 the type of the first branch that is not NULL.
* Exasol 2025 types `TO_TIMESTAMP` over text as `TIMESTAMP(9)`, over a DATE as `TIMESTAMP(0)`, and over a `TIMESTAMP(p)` as `TIMESTAMP(p)`. Exasol 8 has only `TIMESTAMP(3)`, so it types every TIMESTAMP result, a TIMESTAMP literal, and `ADD_HOURS` and `ADD_MINUTES` over a DATE as `TIMESTAMP(3)`, and cuts the digits beyond the millisecond.
* The typed pass also tracks the fractional digits a TIMESTAMP's values hold, and the scan computes the value at the unit that holds them, so microseconds unless they exceed 6. A TIMESTAMP literal holds its significant digits, so `TIMESTAMP '9999-12-30 00:00:00.000000000'` holds 0 though Exasol types it `TIMESTAMP(9)`. A `TO_TIMESTAMP` holds the `n` of its format's `FFn`, or 0, at most its type's precision. A branch form holds the most digits among its branches, and every other form the digits of its argument.
* The pushdown reads the version from its UDF context: a major below 2025 is Exasol 8, any other numeric major is Exasol 2025.

## Scenarios

### Scenario: The typed pass tells a DATE from a TIMESTAMP

* *GIVEN* a scan expression that contains a DATE or `TIMESTAMP(p)` column, a DATE or TIMESTAMP literal, a CAST to DATE or `TIMESTAMP(p)`, an `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES` call, a day count added to or subtracted from one of them with `+` or `-`, a `DATE_TRUNC`, `TO_DATE`, or `TO_TIMESTAMP` call, or a `MIN`, `MAX`, CASE, `COALESCE`, `GREATEST`, `LEAST`, or `NULLIF` over one of them
* *WHEN* `ScanTyping::render_expression` types the expression
* *THEN* the typed pass SHALL derive DATE for a DATE column, a DATE literal, a CAST to DATE, `TO_DATE`, and `ADD_DAYS` or `ADD_WEEKS` over a DATE
* *AND* it SHALL derive `TIMESTAMP(p)` for a `TIMESTAMP(p)` column, a CAST to `TIMESTAMP(p)`, and any of the four functions over a `TIMESTAMP(p)`
* *AND* `x + n`, `n + x`, and `x - n` SHALL keep the type of `x` when `x` is a DATE and `n` is a number, a BOOLEAN, or NULL, or when `x` is a `TIMESTAMP(p)` and `n` is an integer, a BOOLEAN, or NULL, and a DATE minus a DATE SHALL be an integer, so it can serve as a day count
* *AND* `MIN`, `MAX`, and `DATE_TRUNC` SHALL keep the type of their DATE or TIMESTAMP argument, and `NULLIF` the type of its first argument
* *AND* a CASE, `COALESCE`, `GREATEST`, or `LEAST` over only dates or only timestamps SHALL take the type both Exasol versions give it, NULL branches aside, and the scan SHALL compute its value at that type's precision
* *AND* a `TIMESTAMP WITH LOCAL TIME ZONE` value SHALL get no DATE or TIMESTAMP type
* *AND* a DATE or TIMESTAMP value converted to text SHALL still decline, because Exasol formats both by session settings (`pushdown-types/pushdown-planning-scan-text-conversion`)

### Scenario: A TIMESTAMP computes at the unit of the digits its values hold

* *GIVEN* a scan expression over a `TO_TIMESTAMP` whose format has no `FF9`, such as `ADD_DAYS(TO_TIMESTAMP(s, 'YYYY-MM-DD'), 1)`, a CASE over it and a DATE, or a comparison of it with a TIMESTAMP literal, or over a TIMESTAMP literal whose trailing fractional digits are zeros, such as `ADD_DAYS(TIMESTAMP '9999-12-30 00:00:00.000000000', -id)`, `GREATEST(TIMESTAMP '9999-12-30 00:00:00.000000000', ts)`, or a CASE over that literal and a TIMESTAMP column
* *WHEN* `ScanTyping::render_expression` types it on Exasol 2025, which types `TO_TIMESTAMP` and such a literal `TIMESTAMP(9)`
* *THEN* the typed pass SHALL keep `TIMESTAMP(9)` as its type, and SHALL cast it and every operand it meets to the unit holding the digits its values hold, never to nanoseconds
* *AND* the query SHALL return the rows native Exasol returns for a value such as `9999-12-30`

### Scenario: The typed pass derives each version's type for a version-dependent date form

* *GIVEN* a scan expression that is a TIMESTAMP literal, `TO_TIMESTAMP`, `ADD_HOURS` or `ADD_MINUTES` over a DATE, or a CASE, `COALESCE`, `GREATEST`, or `LEAST` over a DATE and a TIMESTAMP
* *WHEN* `ScanTyping::render_expression` types it on Exasol 8 or Exasol 2025
* *THEN* on Exasol 2025 the typed pass SHALL derive `TIMESTAMP(p)` for a literal that spells `p` fractional-second digits, trailing zeros included, `TIMESTAMP(0)` for `ADD_HOURS` or `ADD_MINUTES` over a DATE, the `TO_TIMESTAMP` type of the Background, and the TIMESTAMP's type for a branch form
* *AND* on Exasol 8 it SHALL derive `TIMESTAMP(3)` for each of them except a branch form, which takes the type of its first branch that is not NULL
* *AND* the scan SHALL cast each other branch of a branch form to the derived type

### Scenario: An unknown Exasol version gives no form a version-dependent exact type

* *GIVEN* a pushdown whose UDF context reports a database version with no numeric major
* *WHEN* `ScanTyping::render_expression` types a form whose type differs between Exasol 8 and 2025 (Background)
* *THEN* the typed pass SHALL derive an exact type only where both versions agree, such as `TIMESTAMP(3)` for a literal with 3 fractional digits
* *AND* a CASE over a DATE and a TIMESTAMP SHALL get no type, and `TO_TIMESTAMP`, a literal with other than 3 fractional digits, and `ADD_HOURS` or `ADD_MINUTES` over a DATE SHALL get no precision

### Scenario: ADD_DAYS and ADD_WEEKS over a DATE return a DATE from the scan

* *GIVEN* a `function_scalar` node named `ADD_DAYS` or `ADD_WEEKS` whose first argument the typed pass derives as DATE and whose second argument is a number
* *WHEN* `ScanTyping::render_expression` processes the node
* *THEN* the translator SHALL render `vs_add_days(CAST(<arg_sql> AS DATE), <count_sql>)` or `vs_add_weeks(CAST(<arg_sql> AS DATE), <count_sql>)`, which call functions that the scan session registers, so the scan function receives an Arrow `Date32` whatever Arrow type holds the argument
* *AND* the scan SHALL return the date plus the rounded count of days, or plus seven days per rounded count of weeks, as a DATE
* *AND* a query that uses the function in a select list, a WHERE filter, a GROUP BY key, or an aggregate argument SHALL return the rows native Exasol returns
* *AND* the adapter SHALL advertise `FN_ADD_DAYS` and `FN_ADD_WEEKS`

### Scenario: ADD_HOURS and ADD_MINUTES over a DATE return a timestamp from the scan

* *GIVEN* a `function_scalar` node named `ADD_HOURS` or `ADD_MINUTES` whose first argument the typed pass derives as DATE and whose second argument is a number
* *WHEN* `ScanTyping::render_expression` processes the node
* *THEN* the translator SHALL render `vs_add_hours(CAST(<arg_sql> AS DATE), <count_sql>)` or `vs_add_minutes(CAST(<arg_sql> AS DATE), <count_sql>)`
* *AND* the scan SHALL return midnight of the date plus the rounded count of hours or minutes, as a timestamp without fractional seconds, which equals Exasol's `TIMESTAMP(0)` result
* *AND* a query that uses the function in a select list, a WHERE filter, a GROUP BY key, or an aggregate argument SHALL return the rows native Exasol returns
* *AND* the adapter SHALL advertise `FN_ADD_HOURS` and `FN_ADD_MINUTES`

### Scenario: The four functions over a TIMESTAMP keep its fractional seconds in the scan

* *GIVEN* an `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES` node whose first argument the typed pass derives as a TIMESTAMP
* *WHEN* `ScanTyping::render_expression` processes the node
* *THEN* the translator SHALL render the function's `vs_add_*` call with the first argument as `CAST(<arg_sql> AS TIMESTAMP(6))` for a precision from 0 to 6 and `CAST(<arg_sql> AS TIMESTAMP(9))` for a precision from 7 to 9, so the scan function receives a microsecond or nanosecond timestamp without a time zone, which holds every fractional-second digit of the argument
* *AND* the scan SHALL return a microsecond timestamp over a microsecond argument and a nanosecond timestamp over a nanosecond argument
* *AND* the scan SHALL return the timestamp plus the rounded count of days, weeks, hours, or minutes, with every fractional-second digit of the argument kept
* *AND* a result that crosses a month end, a leap day, or a year end SHALL be the date and time native Exasol returns
* *AND* a query that uses the function in a select list, a WHERE filter, a GROUP BY key, or an aggregate argument SHALL return the rows native Exasol returns

### Scenario: The scan rounds a fractional count as Exasol does

* *GIVEN* a count that is a DECIMAL with a scale above 0, a DOUBLE, a BOOLEAN, or NULL
* *WHEN* the scan computes one of the four functions
* *THEN* the scan SHALL round an exact count half away from zero, so 2.5 adds 3, -2.5 adds -3, and 2.49 adds 2
* *AND* the scan SHALL round a DOUBLE count `x` to `sign(x) * floor(|x| + 0.5)` in double arithmetic, as Exasol does, so 0.49999999999999994 adds 1
* *AND* `ADD_WEEKS` SHALL round the count of weeks before it converts weeks to days
* *AND* a BOOLEAN count SHALL add 1 for TRUE and 0 for FALSE, as Exasol converts it, and a NULL count or a NULL first argument SHALL return NULL
* *AND* a NaN or infinite DOUBLE count SHALL fail the query with an error whose message starts with `data exception - numeric value out of range`, recorded in the session's failure slot

### Scenario: A result outside Exasol's datetime range fails the query

* *GIVEN* a row whose result lies after 9999-12-31, or after 9999-12-31 23:59:59.999999 for a timestamp, or before 0001-01-01
* *WHEN* the scan computes the function in a select list, a WHERE filter, or an aggregate argument
* *THEN* the query SHALL fail with an error whose message starts with `data exception - datetime field overflow` for a result after the range and `data exception - datetime field underflow` for a result before it, as native Exasol's error does
* *AND* the scan SHALL record the error in the session's failure slot, so the message survives the Parquet row filter
* *AND* an `ADD_DAYS` or `ADD_WEEKS` count outside -999,999,999 to 999,999,999 SHALL fail the query with an error whose message starts with `data exception - numeric value out of range`, where the scan checks a DOUBLE count before rounding and an exact count after rounding, as native Exasol does
* *AND* an `ADD_HOURS` or `ADD_MINUTES` count that is not a literal and whose nanoseconds exceed 128 bits (about 4.7e25 hours or 2.8e27 minutes) SHALL fail the query with an error whose message starts with `data exception - numeric value out of range`, as native Exasol's does, and a smaller count whose result lies outside the range SHALL fail as an overflow or underflow
* *AND* on Exasol 8, which the scan reads from the database version in its UDF context, the limit SHALL instead be a rounded count whose milliseconds exceed 999,999,999,999,999,999 (277,777,777,777 hours or 16,666,666,666,666 minutes), as native Exasol 8's is
* *AND* a NULL argument SHALL return NULL whatever the count, as native Exasol does
* *AND* the scan MUST NOT return a row, a NULL, or a clamped value in place of the failure

### Scenario: A result outside the nanosecond range fails the query

* *GIVEN* an `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES` call over a `TIMESTAMP(7)` to `TIMESTAMP(9)` argument, whose result for a row lies after 2262-04-11 23:47:16.854775807 or before 1677-09-21 00:12:43.145224192 but inside Exasol's range
* *WHEN* the scan computes the call
* *THEN* the query SHALL fail with an error whose message starts with `data exception - datetime field overflow` for a result after the nanosecond range and `data exception - datetime field underflow` for a result before it, and names the `TIMESTAMP(7)` to `TIMESTAMP(9)` limit
* *AND* the scan MUST NOT return a row, a NULL, or a wrapped value in place of the failure
* *AND* `docs/semantic-differences.md` SHALL list this difference from native Exasol, which returns the timestamp, together with a comparison of such a call or a `TIMESTAMP(9)` column with a timestamp literal outside the nanosecond range, such as a 9999-12-31 sentinel, which fails in the scan

### Scenario: A date before 1582-10-15 follows the proleptic Gregorian calendar in the scan

* *GIVEN* an `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES` call that the scan computes, whose argument or result lies before 1582-10-15
* *WHEN* the scan computes the call
* *THEN* the scan SHALL add the count in the proleptic Gregorian calendar, which extends the Gregorian calendar to dates before 1582-10-15, so an argument of 1500-03-01 with a count of -1 day returns 1500-02-28
* *AND* the scan MUST NOT fail the query or return NULL for such a value
* *AND* `docs/semantic-differences.md` SHALL list this difference from native Exasol, which uses the Julian calendar before 1582-10-15 and returns 1500-02-29 for the same call

### Scenario: A form the scan cannot match runs in Exasol

* *GIVEN* an `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES` node whose first argument is a `TIMESTAMP WITH LOCAL TIME ZONE` value, text, a NULL literal, or an expression without a derived DATE or TIMESTAMP type, such as `TO_TIMESTAMP` on an unknown Exasol version, or whose count is text, a DATE, or a TIMESTAMP, or whose count is a numeric literal with a magnitude above 1e10
* *WHEN* `ScanTyping::render_expression` processes the node
* *THEN* `ScanTyping::render_expression` SHALL return `Err`, and the expression SHALL take its path's fallback, so Exasol computes the function
* *AND* the query SHALL return the rows native Exasol returns
* *AND* a text argument or count SHALL decline, because Exasol reads text by the session's NLS settings
* *AND* a numeric literal count with a magnitude above 1e10 SHALL decline, because Exasol rejects a constant `ADD_HOURS` or `ADD_MINUTES` count whose nanoseconds exceed 36 digits before it reads a row
* *AND* `docs/capabilities.md` SHALL list the argument forms that run in Exasol
* *AND* the adapter SHALL still advertise the four capabilities, because the fallback computes each declined form in Exasol SQL

### Scenario: The four functions render verbatim in the Exasol dialect

* *GIVEN* a `function_scalar` node named `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES` with two arguments
* *WHEN* `render_expression_exasol` processes the node
* *THEN* the translator SHALL return `<NAME>(<arg_sql>, <count_sql>)` with the function's uppercased Exasol name, both arguments rendered in the Exasol dialect, and the argument order preserved
* *AND* the fragment MUST NOT contain `vs_add_`, because Exasol has no such function

### Scenario: A day count added to or subtracted from a date runs in the scan as ADD_DAYS

* *GIVEN* an expression `x + n`, `n + x`, or `x - n`, where the typed pass derives `x` as a DATE and `n` is a number, a BOOLEAN, or NULL, or derives `x` as a TIMESTAMP and `n` as an integer, a BOOLEAN, or NULL, such as `ts + 1`, `1 + ts`, `ts - id`, `d + 0.5`, or `d + flag`
* *WHEN* the adapter renders it for the scan
* *THEN* it SHALL render the `vs_add_days` call that `ADD_DAYS(x, n)` renders to, and for `x - n` the same call with the count negated
* *AND* the scan SHALL round and limit the count, limit the result, and follow the calendar as it does for `ADD_DAYS`, so `DATE '2024-01-01' - 1.25` is `2023-12-31`, and `DATE '9999-12-31' + 1` fails the query with `data exception - datetime field overflow`
* *AND* a subtracted negative count SHALL add its magnitude, so `ts - -1` is one day after `ts`
* *AND* a query that uses the expression in a select list, a WHERE filter, a GROUP BY key, or an aggregate argument SHALL return the rows native Exasol returns, whether the session's `TIMESTAMP_ARITHMETIC_BEHAVIOR` is `INTERVAL` or `DOUBLE`
* *AND* an Exasol wrapper SHALL render the expression with its own operator, as `(<left> + <right>)` or `(<left> - <right>)`
* *AND* `docs/semantic-differences.md` SHALL name `+` and `-` wherever it lists a difference of `ADD_DAYS` from native Exasol

### Scenario: A GROUP BY key that adds a day count to a date splits without being selected

* *GIVEN* a grouped request whose `groupBy` holds `x + n`, `n + x`, or `x - n` over a DATE or TIMESTAMP `x` and a day count `n` that the scan computes, such as `SELECT COUNT(*) FROM t GROUP BY ts + 1`
* *WHEN* the adapter plans the request, with the key in the select list or absent from it
* *THEN* the key SHALL take the type of `x`, and each shard SHALL compute a partial aggregate per key that Exasol merges
* *AND* the result SHALL equal native Exasol over the same rows

### Scenario: A count that may hold a fraction, added to a TIMESTAMP, runs in Exasol

* *GIVEN* an expression `ts + n`, `n + ts`, or `ts - n` over a TIMESTAMP `ts` and a number `n` whose type is not an integer, such as `ts + 0.5`, `ts - decimal_col` over a `DECIMAL(10,2)`, or `ts + double_col`
* *WHEN* the adapter renders it for the scan
* *THEN* the adapter SHALL decline it by the type of `n`, whatever values `n` holds, so Exasol computes it
* *AND* the query SHALL return the rows native Exasol returns under the session's `TIMESTAMP_ARITHMETIC_BEHAVIOR`, which the pushdown request does not state: `TIMESTAMP '2024-01-01 00:00:00' + 0.5` is `2024-01-02 00:00:00` under `INTERVAL` and `2024-01-01 12:00:00` under `DOUBLE`
* *AND* the scan SHALL still compute `ADD_DAYS(ts, n)` and `d + n` over a DATE `d`, which round the count under both settings

### Scenario: Date arithmetic that adds no day count runs in Exasol

* *GIVEN* a `+` or `-` with a DATE or TIMESTAMP operand that is neither a day count added to or subtracted from it nor a DATE minus a DATE, such as `ts - ts`, `ts - d`, `d + '1'`, or a DATE plus a value whose type the typed pass does not derive
* *WHEN* the adapter renders it for the scan
* *THEN* the adapter SHALL decline it, and the expression SHALL take its path's fallback, so Exasol computes it
* *AND* a TIMESTAMP whose precision the typed pass does not derive, and a numeric literal count with a magnitude above 1e10, SHALL decline too, as they do for `ADD_DAYS`
* *AND* the scan SHALL still compute a DATE minus a DATE
* *AND* the query SHALL return the rows or the error native Exasol returns
* *AND* `docs/capabilities.md` SHALL list the forms of `+` and `-` over a DATE or TIMESTAMP that run in Exasol
