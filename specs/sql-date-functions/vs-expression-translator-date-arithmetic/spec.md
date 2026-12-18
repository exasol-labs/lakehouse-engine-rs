# Feature: VS Expression Translator, Date Arithmetic

The scan computes a day count added to or subtracted from a DATE or TIMESTAMP with `+` or `-` as `ADD_DAYS` (`sql-date-functions/vs-expression-translator-date-add-fns`), when a count added to a TIMESTAMP is whole. Exasol computes every other `+` or `-` over a DATE or TIMESTAMP, except the difference of two dates.

## Background

* Exasol returns a DATE from `ADD_DAYS` and `ADD_WEEKS` over a DATE, a `TIMESTAMP(0)` from `ADD_HOURS` and `ADD_MINUTES` over a DATE, and a `TIMESTAMP(p)` from all four over a `TIMESTAMP(p)`. It rounds a fractional count half away from zero before it adds the count, and fails a result outside its DATE and TIMESTAMP range of 0001-01-01 to 9999-12-31.
* The scan declares each computed output column with the type Exasol states in `selectListDataTypes` and casts the computed value to it (`datafusion-scan/scan-execution-value-conversion`). A declined expression takes its path's fallback (`pushdown-types/pushdown-planning-scan-text-conversion`), so Exasol computes it.
* The typed pass derives each date form's Exasol type for the running version, and the fractional digits its values hold, as `pushdown-types/pushdown-planning-date-types` states.

## Scenarios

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
