# Feature: Pushdown Planning, Date Types

The typed pass derives the Exasol type of each DATE and TIMESTAMP expression for the running Exasol version, and the fractional digits its values hold, so the scan declares and computes each date form as native Exasol types it.

## Background

* The scan declares each computed output column with the type Exasol states in `selectListDataTypes` and casts the computed value to it (`datafusion-scan/scan-execution-value-conversion`). A declined expression takes its path's fallback (`pushdown-types/pushdown-planning-scan-text-conversion`), so Exasol computes it.
* The pushdown reads the version from its UDF context: a major below 2025 is Exasol 8, any other numeric major is Exasol 2025. Exasol sends `COALESCE` and `NULLIF` as CASE expressions. Exasol 8 and 2025 give a CASE, `GREATEST`, or `LEAST` over only dates a DATE, and one over a `TIMESTAMP(p)` and a `TIMESTAMP(q)` a `TIMESTAMP(max(p, q))`. Over a DATE and a TIMESTAMP, Exasol 2025 gives the TIMESTAMP's type and Exasol 8 the type of the first branch that is not NULL. Exasol 2025 types `TO_TIMESTAMP` over text as `TIMESTAMP(9)`, over a DATE as `TIMESTAMP(0)`, and over a `TIMESTAMP(p)` as `TIMESTAMP(p)`. Exasol 8 has only `TIMESTAMP(3)`, so it types every TIMESTAMP result, a TIMESTAMP literal, and `ADD_HOURS` and `ADD_MINUTES` over a DATE as `TIMESTAMP(3)`, and cuts the digits beyond the millisecond.
* The typed pass also tracks the fractional digits a TIMESTAMP's values hold, and the scan computes the value at the unit that holds them, so microseconds unless they exceed 6. A TIMESTAMP literal holds its significant digits, so `TIMESTAMP '9999-12-30 00:00:00.000000000'` holds 0 though Exasol types it `TIMESTAMP(9)`. A `TO_TIMESTAMP` holds the `n` of its format's `FFn`, or 0, at most its type's precision. A branch form holds the most digits among its branches. `DATE_TRUNC` over a value with more than 6 digits holds 6 (`sql-date-functions/vs-expression-translator-date-fns`), and every other form the digits of its argument.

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
* *AND* the scan SHALL bring the branches of a branch form to one unit by the unit rule (`pushdown-types/pushdown-planning-timestamp-literal-precision`)

### Scenario: An unknown Exasol version gives no form a version-dependent exact type

* *GIVEN* a pushdown whose UDF context reports a database version with no numeric major
* *WHEN* `ScanTyping::render_expression` types a form whose type differs between Exasol 8 and 2025 (Background)
* *THEN* the typed pass SHALL derive an exact type only where both versions agree, such as `TIMESTAMP(3)` for a literal with 3 fractional digits
* *AND* a CASE over a DATE and a TIMESTAMP SHALL get no type, and `TO_TIMESTAMP`, a literal with other than 3 fractional digits, and `ADD_HOURS` or `ADD_MINUTES` over a DATE SHALL get no precision
