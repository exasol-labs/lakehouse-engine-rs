# Feature: Pushdown Planning, Timestamp Units

One rule of the typed pass decides the unit in which the scan computes each DATE and TIMESTAMP value wherever two of them meet, so a comparison, a join key, or a branch form returns the rows native Exasol returns across Exasol's whole date range. The scan refuses any plan that converts a coarser value to nanoseconds, and every failure at the nanosecond limit reports one message.

## Background

* Exasol compares and unifies DATE and TIMESTAMP values at their full precision from 0001-01-01 to 9999-12-31. A bare `TIMESTAMP` declaration holds 3 fractional digits.
* The scan holds a value with at most 6 fractional digits in a microsecond or coarser Arrow timestamp, which spans Exasol's whole range. It holds a value with more digits in a nanosecond timestamp, which spans only 1677-09-21 00:12:43.145224192 to 2262-04-11 23:47:16.854775807.
* Where the scan SQL leaves two timestamp units, or a DATE and a timestamp, to DataFusion, DataFusion converts both to the finer unit, and a DATE to nanoseconds.
* File pruning converts a timestamp literal at the column's unit, which is nanoseconds only for an Iceberg `timestamp_ns` or `timestamptz_ns` column.
* On Exasol 8.x every timestamp column is declared at milliseconds whatever its source unit, so a native copy cannot hold a finer source value. A comparison there runs at the source unit, the named Exasol 8.x target-type limitation.

## Scenarios

### Scenario: A timestamp filter compares at full precision

* *GIVEN* an operand of Exasol type `TIMESTAMP(p)`, and a timestamp literal with more than `p` significant fractional digits
* *AND* the operand's values and the literal lie anywhere from 0001-01-01 to 9999-12-31, also outside 1677-09-21 to 2262-04-11, unless the operand itself fails there (`sql-date-functions/vs-expression-translator-date-fns`)
* *AND* the operand is a column declared with the `p` fractional digits of its source unit, a CAST, a date addition, `DATE_TRUNC`, `NULLIF`, or a CASE, `COALESCE`, `GREATEST`, or `LEAST`
* *WHEN* a filter compares the operand with the literal through `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, or `IN`, with the literal on either side, under `NOT`, or inside `OR`
* *THEN* the query SHALL return the rows native Exasol returns for the same values
* *AND* a DATE operand SHALL compare with the literal as written, at the unit that holds the literal
* *AND* the DataFusion dialect SHALL render a literal with more than 6 significant fractional digits at nanosecond precision
* *AND* file pruning SHALL derive no bound from a literal with more significant fractional digits than the column's unit holds

### Scenario: Operands without nanoseconds meet at the finer unit

* *GIVEN* two DATE or TIMESTAMP operands whose values hold at most 6 fractional digits, of different units, such as a DATE and a `TIMESTAMP(6)` or a `TIMESTAMP(0)` and a `TIMESTAMP(6)`
* *AND* an expression compares them through `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, a simple CASE, or a broadcast join key, or brings them to one type through a CASE, `COALESCE`, `GREATEST`, `LEAST`, or `NULLIF`
* *AND* a value lies inside 0001-01-01 to 9999-12-31 but outside 1677-09-21 to 2262-04-11
* *WHEN* the scan computes the expression in a filter, the select list, or a broadcast join condition
* *THEN* the query SHALL return the rows native Exasol returns
* *AND* the typed pass SHALL cast each operand to the unit that holds the most fractional digits the operands' values hold, so the scan SQL leaves no unit conversion to DataFusion and no value reaches nanoseconds
* *AND* a branch form that Exasol 8 brings to a DATE SHALL cast each TIMESTAMP to DATE instead (`pushdown-types/pushdown-planning-date-types`)

### Scenario: A nanosecond operand compares with a coarser operand as exact counts

* *GIVEN* an operand whose values hold more than 6 fractional digits, such as a `TIMESTAMP(9)` column or an `FF9` parse, and a coarser operand: a DATE or TIMESTAMP column, an expression, or a timestamp literal with at most 6 significant fractional digits outside 1677-09-21 to 2262-04-11
* *AND* the coarser operand's values may lie anywhere from 0001-01-01 to 9999-12-31, such as a 0001-01-01 or 9999-12-31 sentinel
* *WHEN* the scan compares the two through `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, a simple CASE, or a broadcast join key, as a filter, under `NOT`, or as a select-list item
* *THEN* the query SHALL return the rows and values native Exasol returns, inner and left outer joins included, and MUST NOT fail on any value
* *AND* the typed pass SHALL compare each operand as its exact DECIMAL count of nanoseconds since 1970-01-01, built with the same count that `HOURS_BETWEEN`, `MINUTES_BETWEEN`, and `SECONDS_BETWEEN` use (`sql-date-functions/vs-expression-translator-date-diff-fns`)
* *AND* a NULL operand SHALL keep the comparison NULL, so a comparison under `NOT` returns native Exasol's rows
* *AND* the comparison SHALL stay in the scan, and a join on such keys SHALL stay an equi-join that the scan computes as a hash join

### Scenario: A comparison over a result with more than 6 fractional digits runs in the scan

* *GIVEN* an `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES` call, a day count added to or subtracted from a date, or a `TO_TIMESTAMP`, whose result holds more than 6 fractional digits, such as `ADD_DAYS(ts_ns, 100000)`, whose result lies after 2262-04-11
* *WHEN* the scan compares it with a DATE or TIMESTAMP operand through `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, or `BETWEEN`, as a filter or under `NOT`
* *THEN* the query SHALL return the rows native Exasol returns and MUST NOT fail on a result anywhere from 0001-01-01 to 9999-12-31
* *AND* the scan SHALL compute the result as its exact DECIMAL count of nanoseconds since 1970-01-01, in the count form of its scan function (`vs_add_*_ns_count` or `vs_to_timestamp_ns_count`), and compare it with the other operand's count, so the filter runs in the scan
* *AND* the count form SHALL fail where Exasol fails, such as on a result after 9999-12-31
* *AND* a comparison whose other operand the scan cannot count, such as a literal with more than 6 significant fractional digits outside 1677-09-21 to 2262-04-11, or whose result is itself an operand of another function, SHALL decline

### Scenario: A comparison with a nanosecond column keeps statistics pruning

* *GIVEN* a filter that compares a nanosecond column with a timestamp literal through `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, or `IN`
* *WHEN* the scan applies the filter to Parquet files with row-group statistics
* *THEN* a literal inside 1677-09-21 to 2262-04-11 SHALL render at nanosecond precision and compare with the column directly, so the filter runs in the scan and prunes the row groups whose statistics exclude it
* *AND* a literal after 2262-04-11 compared through `=`, `>`, or `>=` SHALL prune every row group, because no nanosecond value can match it
* *AND* both filters SHALL return the rows native Exasol returns

### Scenario: A branch form that mixes nanoseconds with a coarser value runs in Exasol

* *GIVEN* a CASE result, `COALESCE`, `GREATEST`, or `LEAST` over an operand whose values hold more than 6 fractional digits and a coarser DATE or TIMESTAMP operand that is not a literal inside 1677-09-21 to 2262-04-11, such as `GREATEST(ts, ts_ns)`, `CASE ... THEN ts ELSE ts_ns END`, or `COALESCE(ts_ns, TIMESTAMP '9999-12-31 00:00:00.500000001')`
* *WHEN* the typed pass renders it for the scan
* *THEN* the typed pass SHALL decline it, so Exasol computes it through the path's fallback, because a coarser value outside 1677-09-21 to 2262-04-11 has no nanosecond form
* *AND* the query SHALL return the rows native Exasol returns, also when no row needs the coarser value
* *AND* a coarser DATE or TIMESTAMP literal inside 1677-09-21 to 2262-04-11 SHALL render as its nanosecond value, so `COALESCE(ts_ns, TIMESTAMP '2020-01-01 00:00:00')` runs in the scan
* *AND* on Exasol 8, an operand whose source unit is finer than its declared precision SHALL compute at the unit of its declared precision in a branch form, so a branch form over such operands stays in the scan

### Scenario: An expression the rule cannot place runs in Exasol

* *GIVEN* an expression that holds one of two operands: a DATE or TIMESTAMP operand that meets another one where the typed pass does not know how many fractional digits its values hold, such as a `TO_TIMESTAMP` or a literal with other than 3 fractional digits on an Exasol version the adapter cannot read, or a timestamp literal with more than 6 significant fractional digits outside 1677-09-21 to 2262-04-11
* *AND* the literal is not compared with an operand of fewer digits, which floors it (scenario "A timestamp filter compares at full precision")
* *WHEN* the typed pass renders the expression for the scan
* *THEN* the typed pass SHALL decline the expression, so Exasol computes it through the path's fallback
* *AND* the query SHALL return the rows native Exasol returns

### Scenario: A comparison reads each column's unit from its source type

* *GIVEN* a virtual table on Exasol 8, which declares every timestamp column `TIMESTAMP(3)`, with a nanosecond source column and a microsecond or DATE column
* *WHEN* a filter, a select-list item, or a broadcast join key compares the two
* *THEN* the typed pass SHALL take each column's unit from its source type, not from its declared precision, so the nanosecond column compares as exact counts and a 0001-01-01 or 9999-12-31 value MUST NOT fail the query
* *AND* `HOURS_BETWEEN`, `MINUTES_BETWEEN`, and `SECONDS_BETWEEN` SHALL still count each argument at its declared precision (`sql-date-functions/vs-expression-translator-date-diff-fns`)

### Scenario: The scan refuses a plan that converts a coarser value to nanoseconds

* *GIVEN* scan SQL whose DataFusion logical plan, after DataFusion's type coercion, converts a DATE or a second, millisecond, or microsecond timestamp to a nanosecond timestamp
* *WHEN* the scan plans the SQL
* *THEN* the scan SHALL fail the query before it reads a row, with the guard's form of the nanosecond-limit message (scenario "Every failure at the nanosecond limit reports one message"), which names the converted expression
* *AND* the scan MUST NOT refuse a plan whose nanosecond values come from a nanosecond column, a literal with more than 6 significant fractional digits, an `FF7` to `FF9` parse, or a function over them
* *AND* this state SHALL be unreachable for SQL the typed pass renders

### Scenario: Every failure at the nanosecond limit reports one message

* *GIVEN* scan SQL whose `vs_add_*` or `vs_to_timestamp` call computes a nanosecond value that for a row lies outside 1677-09-21 00:12:43.145224192 to 2262-04-11 23:47:16.854775807
* *WHEN* the scan fails the query
* *THEN* the message SHALL start with `data exception - datetime field overflow` for a value after the range and `data exception - datetime field underflow` for one before it
* *AND* it SHALL name the Exasol function and the value, state the exact bound the value passes, and state that the scan computes `TIMESTAMP(7)` to `TIMESTAMP(9)` in nanoseconds
* *AND* this state SHALL be unreachable for SQL the typed pass renders, which declines a date addition or a parse whose result holds more than 6 fractional digits, or compares its count
* *AND* the guard's refusal (scenario "The scan refuses a plan that converts a coarser value to nanoseconds"), which has no row value, SHALL come from the same message builder: it SHALL start with `data exception - datetime field overflow`, name the converted expression, state both bounds of the range, and state that the scan computes `TIMESTAMP(7)` to `TIMESTAMP(9)` in nanoseconds
