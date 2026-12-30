[lakehouse-engine](../README.md) › [Docs](index.md) › Capabilities

---

# Capability Support Overview

Mental model: **DataFusion does the per-shard work inside the UDF. Exasol coordinates across shards and computes everything that is not pushed down.** An advertised capability is not always evaluated by DataFusion: depending on the query shape, the adapter either pushes it into the scan or renders it in Exasol SQL inside the pushdown query it returns, which Exasol evaluates over the scan output. These capabilities are the same for every table, in every [catalog backend](catalogs.md). The adapter advertises a capability only when it can translate that capability or decompose it into a correct partial/merge plan. The [Architecture](architecture.md) page describes the split between per-shard and parent-level work. The [Capability matrix](capability-matrix.md) lists every Exasol capability, including the ones the adapter does not advertise. [Writing efficient queries](query-guide.md) turns these rules into query-writing advice. The [docs index](index.md) lists the full guide set.

## Projection & expressions

The scan reads only the projected columns. The scan also evaluates select-list expressions when DataFusion can render all of them. Otherwise Exasol SQL evaluates them over the scanned columns.

| Capability | Example |
|---|---|
| `SELECTLIST_PROJECTION` | `SELECT id, name` |
| `SELECTLIST_EXPRESSIONS` | `SELECT price * 1.2` |

## Filtering

Translated predicates prune whole data files with Iceberg manifest stats. The predicates then skip row-groups and rows during the scan. Exasol applies the predicates whose capability the adapter does not advertise, such as `REGEXP_LIKE`. A condition DataFusion cannot render runs in Exasol SQL on its own, and the scan still filters on the other conditions of the `AND`. A bare `LIMIT` (no `ORDER BY`) stops the scan early in each shard. Exasol re-applies that `LIMIT` as a cross-shard backstop. With a non-zero `OFFSET`, the shards do not stop early, and Exasol SQL applies the limit and the offset.

| Capability group | Capabilities | Example |
|---|---|---|
| Filter | `FILTER_EXPRESSIONS` | `WHERE region = 'EU'` |
| Logical | `FN_PRED_AND`, `FN_PRED_OR`, `FN_PRED_NOT` | `WHERE a AND NOT b` |
| Comparison | `FN_PRED_EQUAL`, `FN_PRED_NOTEQUAL`, `FN_PRED_LESS`, `FN_PRED_LESSEQUAL`, `FN_PRED_BETWEEN`, `FN_PRED_IN_CONSTLIST`, `FN_PRED_IS_NULL`, `FN_PRED_IS_NOT_NULL`, `FN_PRED_LIKE`, `FN_PRED_LIKE_ESCAPE` | `WHERE qty BETWEEN 1 AND 10` |
| Literals | `LITERAL_BOOL`, `LITERAL_DATE`, `LITERAL_DOUBLE`, `LITERAL_EXACTNUMERIC`, `LITERAL_NULL`, `LITERAL_STRING`, `LITERAL_TIMESTAMP`, `LITERAL_TIMESTAMP_UTC` | `WHERE d = DATE '2024-01-01'` |
| Limit | `LIMIT` | `... LIMIT 100` |
| Limit with offset | `LIMIT_WITH_OFFSET` | `... LIMIT 20 OFFSET 40` |
| Ordered top-N | `ORDER_BY_COLUMN` | `... ORDER BY price DESC LIMIT 20` |
| Ordered by expression | `ORDER_BY_EXPRESSION` | `... ORDER BY price * discount DESC` |

`FN_PRED_GREATER` and `FN_PRED_GREATEREQUAL` are not Exasol capability names. Exasol normalizes `a > b` to `b < a` before the predicate reaches the adapter.

### File pruning

A filter prunes files at plan time only where it compares a bare column with a literal: `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, `IS [NOT] NULL`, and `LIKE` with a literal prefix, combined by `AND`, `OR`, and `NOT`. Exasol folds constant expressions such as `TO_DATE('01.11.2026', 'DD.MM.YYYY')` into literals first. A function over the column (`YEAR(d) = 2026`, `CAST(d AS VARCHAR) LIKE '2026%'`) or a comparison of two columns prunes nothing, so write a range instead: `d >= DATE '2026-01-01' AND d < DATE '2027-01-01'`.

A `LIKE` without `ESCAPE` prunes with `\` as its escape character, Exasol's default `DEFAULT_LIKE_ESCAPE_CHARACTER`, so `name LIKE 'x\_%'` prunes by the prefix `x_`. A session that sets another default gets different rows, see [Semantic differences](semantic-differences.md#like-under-a-changed-default_like_escape_character).

A literal prunes only when the column's type holds it exactly. `f > 0.2` on a 32-bit `float` column, `amount = 1.555` on a `decimal(10,2)` column, and a timestamp literal finer than the column's unit prune nothing, and still return the correct rows. A quoted number compared with an integer column, such as `part_nr = '47'`, prunes as `part_nr = 47` does when it is digits with an optional minus sign and has no more digits than the column's precision, at most 18.

| Format | Prunes by |
|---|---|
| Iceberg | Partition values and per-file column bounds. `LIKE 'ab%'` prunes as `starts_with`. |
| Delta | Partition values and per-file statistics. `LIKE 'ab%'` prunes as `>= 'ab' AND < 'ac'`. |
| Hive partitions (direct storage, Unity Catalog and Glue Parquet) | Partition values only, compared under the declared partition type. Direct storage declares every partition column a string. |

`ORDER BY ... LIMIT n` pushes down as a per-shard bounded top-N when the query reads one table, or
is a two-table broadcast join that leaves Exasol nothing to filter, does not aggregate, and sorts
only by bare projected columns that are not JSON-fallback typed, or by constants. DataFusion runs a
`TopK`, not a full sort. Each shard emits only its own local top-`n` rows. Exasol SQL then merges the `shard_count × n` rows with a final `ORDER BY ... LIMIT n`.
The per-shard bounded top-N never carries an offset. A non-zero offset always
declines to the row-scan wrapper. That wrapper renders the full `ORDER BY ... LIMIT n OFFSET m`
window itself.

The adapter also advertises `ORDER_BY_EXPRESSION` (issue #198). A sort key that is an expression,
not a bare column, does not qualify for the bounded top-N above. Three paths still render the
result in the correct order:

- The single-table, no-join, no-`GROUP BY` row-scan wrapper adds the base columns of the
  expression as hidden columns, then renders the sort expression in the Exasol dialect over them.
  This path gives correctness only, as an unbounded full scan, not a per-shard top-N.
- The grouped-merge path renders an aggregate `ORDER BY` over the partial and merge columns. A
  sort aggregate that the select list does not carry gets a partial column of its own. When the
  sort key is neither a group key nor an aggregate that splits, such as `COUNT(DISTINCT x)`, this
  path routes to the plain `GROUP BY` wrapper instead.
- The qualified single-table, N-scan join wrapper renders any sortable expression directly,
  because it already qualifies column references.

Exasol does not re-sort once the adapter advertises `ORDER_BY_COLUMN` and `ORDER_BY_EXPRESSION`,
so the adapter renders every sort key Exasol pushes in Exasol SQL, except a constant. Exasol reads a
bare number in `ORDER BY` as a select-list position, and a constant does not change the order, so
the adapter drops it. An `ORDER BY` of constants only with no `OFFSET` runs as a bare `LIMIT`. With
an `OFFSET` it orders by one `FALSE` key, because Exasol rejects `OFFSET` without `ORDER BY`.

The adapter also cannot bound these `ORDER BY` shapes as a per-shard top-N:

- a join, except a two-table broadcast join that leaves Exasol nothing to filter
- a `GROUP BY` or an aggregate
- an unprojected sort key
- a JSON-fallback-typed sort key

For these shapes the adapter renders the final `ORDER BY` and `LIMIT` in Exasol SQL over the
full scan.

## Scalar functions

The scan computes these functions when DataFusion can render the filter condition or the whole select list that contains them. Otherwise the adapter renders them in Exasol SQL, and Exasol computes them over the scanned columns. The forms listed below run in Exasol SQL even when the rest of the expression could run in the scan. A few of these functions return a different result than native Exasol for some inputs. [Semantic differences](semantic-differences.md) lists them.

| Family | Capabilities | Example |
|---|---|---|
| Arithmetic | `FN_ADD`, `FN_SUB`, `FN_MULT`, `FN_FLOAT_DIV`, `FN_DIV`, `FN_NEG` | `SELECT price * discount` |
| Math | `FN_ABS`, `FN_ACOS`, `FN_ASIN`, `FN_ATAN`, `FN_ATAN2`, `FN_CEIL`, `FN_COS`, `FN_COSH`, `FN_COT`, `FN_DEGREES`, `FN_EXP`, `FN_FLOOR`, `FN_LN`, `FN_LOG`, `FN_MOD`, `FN_POWER`, `FN_RADIANS`, `FN_ROUND`, `FN_SIGN`, `FN_SIN`, `FN_SINH`, `FN_SQRT`, `FN_TAN`, `FN_TANH`, `FN_TRUNC` | `SELECT ROUND(amt, 2)` |
| String | `FN_ASCII`, `FN_CHR`, `FN_CONCAT`, `FN_INITCAP`, `FN_INSTR`, `FN_LEFT`, `FN_LENGTH`, `FN_LOCATE`, `FN_LOWER`, `FN_LPAD`, `FN_LTRIM`, `FN_OCTET_LENGTH`, `FN_REPEAT`, `FN_REPLACE`, `FN_REVERSE`, `FN_RIGHT`, `FN_RPAD`, `FN_RTRIM`, `FN_SUBSTR`, `FN_TRANSLATE`, `FN_TRIM`, `FN_UNICODE`, `FN_UNICODECHR`, `FN_UPPER` | `WHERE UPPER(code) = 'AB'` |
| Conversion | `FN_CAST` | `SELECT CAST(id AS VARCHAR(20))` |
| Date / time | `FN_ADD_DAYS`, `FN_ADD_HOURS`, `FN_ADD_MINUTES`, `FN_ADD_WEEKS`, `FN_DATE_TRUNC`, `FN_DAY`, `FN_DAYS_BETWEEN`, `FN_EXTRACT`, `FN_HOUR`, `FN_HOURS_BETWEEN`, `FN_MINUTE`, `FN_MINUTES_BETWEEN`, `FN_MONTH`, `FN_SECOND`, `FN_SECONDS_BETWEEN`, `FN_TO_DATE`, `FN_TO_TIMESTAMP`, `FN_WEEK`, `FN_YEAR` | `WHERE YEAR(ts) = 2024` |
| Clock | `FN_CURRENT_DATE`, `FN_CURRENT_TIMESTAMP`, `FN_LOCALTIMESTAMP`, `FN_SYSDATE`, `FN_SYSTIMESTAMP` | `WHERE created_at < CURRENT_TIMESTAMP` |
| Conditional | `FN_CASE`, `FN_GREATEST`, `FN_LEAST`, `FN_NULLIFZERO`, `FN_ZEROIFNULL` | `SELECT CASE WHEN x > 0 THEN 'p' END` |
| JSON | `FN_JSON_VALUE` | `WHERE JSON_VALUE(doc, '$.locale') = 'de_DE'` |

`ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, and `ADD_MINUTES` run in the scan when the adapter knows the argument's `DATE` or `TIMESTAMP` type and the count is a number. Otherwise they run in Exasol SQL. For a result with more than 6 fractional digits, see [`TIMESTAMP(9)` values](#timestamp9-values). Before 1582-10-15 a result can differ from native Exasol's Julian calendar ([Semantic differences](semantic-differences.md#dates-before-1582-10-15)). An argument narrowed to fewer fractional digits before 1970 can differ from native Exasol by one unit of the target precision ([Semantic differences](semantic-differences.md#timestamps-before-1970-narrowed-to-fewer-fractional-digits)).

`d + n`, `n + d`, and `d - n` over a `DATE` `d` and a number or `BOOLEAN` `n`, or over a `TIMESTAMP` `d` and an integer or `BOOLEAN` `n`, run in the scan as `ADD_DAYS(d, n)` or `ADD_DAYS(d, -n)`, under the same conditions and with the same differences. A `DATE` minus a `DATE` also runs in the scan. Every other `+` or `-` over a `DATE` or `TIMESTAMP`, such as `ts + 0.5`, `ts - ts`, `ts - d`, or `d + '1'`, runs in Exasol SQL. A `TIMESTAMP` plus or minus a `DOUBLE` or a `DECIMAL` with decimal places runs there because its result depends on the session's `TIMESTAMP_ARITHMETIC_BEHAVIOR`, which the adapter can't see. So does `+` or `-` over a `BOOLEAN` and no date, such as `flag + 1`.

`HOURS_BETWEEN`, `MINUTES_BETWEEN`, and `SECONDS_BETWEEN` run in the scan when the adapter knows the `DATE` or `TIMESTAMP` precision of each argument, and return native Exasol's value. Otherwise they run in Exasol SQL. Each argument counts in its own unit, so an argument outside 1677-09-21 to 2262-04-11 returns native Exasol's value ([`TIMESTAMP(9)` values](#timestamp9-values)). An argument narrowed to fewer fractional digits before 1970, such as one cast to `TIMESTAMP(3)` or a microsecond column on Exasol 8, can make the result differ from native Exasol's by one unit of that precision, such as 1 millisecond, so a filter such as `SECONDS_BETWEEN(...) < 0` can return different rows ([Semantic differences](semantic-differences.md#timestamps-before-1970-narrowed-to-fewer-fractional-digits)).

`DATE_TRUNC` runs in the scan when its unit is a literal `microseconds`, `milliseconds`, `second`, `minute`, `hour`, `day`, `month`, `mon`, `quarter`, or `year` and the adapter knows the argument's `DATE` or `TIMESTAMP` type. It returns native Exasol's value across the whole date range. For a `TIMESTAMP` with more than 6 fractional digits, see [`TIMESTAMP(9)` values](#timestamp9-values). A nested `DATE_TRUNC`, such as `DATE_TRUNC('year', DATE_TRUNC('month', d))`, also runs in the scan. `week`, `decade`, `century`, `millennium`, and a unit that is not a literal run in Exasol SQL, `week` because the adapter can't see the session's `NLS_FIRST_DAY_OF_WEEK`. `TRUNC` and `ROUND` run in the scan only over numbers: their `DATE` and `TIMESTAMP` forms, `TRUNC(d)` and `TRUNC(d, 'MM')` alike, run in Exasol SQL. Their digit count must be omitted or, after Exasol evaluates constant expressions, a whole-number literal from -36 to 36, as in `ROUND(n, 2)`. Any other digit count, such as the column in `ROUND(n, i)`, runs in Exasol SQL. A literal digit count over a `DOUBLE` can return a different value than native Exasol ([Semantic differences](semantic-differences.md#results-computed-in-double)).

The adapter replaces each clock function with a `DATE` or `TIMESTAMP` literal, read once per statement from the clock of the node that plans it, so a filter over a clock function runs in the scan and prunes files like a filter over a literal. `SYSDATE` and `SYSTIMESTAMP` fold in `DBTIMEZONE`, which the adapter reads from the `TZ` variable Exasol sets in its VM. The adapter cannot read `SESSIONTIMEZONE`, so `CURRENT_DATE`, `CURRENT_TIMESTAMP`, and `LOCALTIMESTAMP` fold in the zone of the `SESSION_TIME_ZONE` property ([tuning](tuning.md)), or in `DBTIMEZONE` when it is unset. A comparison with a `TIMESTAMP WITH LOCAL TIME ZONE` literal (`LITERAL_TIMESTAMP_UTC`), such as `ts > ADD_HOURS(CURRENT_TIMESTAMP, -1)`, compares with the literal's wall-clock time in that zone and also runs in the scan. A projected `CURRENT_TIMESTAMP` or `TIMESTAMP WITH LOCAL TIME ZONE` literal runs in Exasol SQL and shows the session's own value. [Semantic differences](semantic-differences.md#clock-functions-and-timestamp-with-local-time-zone-literals) lists where the folded values differ from native Exasol.

`DIV` runs in the scan over integer operands. Decimal and DOUBLE operands run in Exasol SQL.

`/` runs in the scan. A divisor that is a literal with no prime factor other than 2 and 5, such as `/ 2`, `/ 25`, or `/ 0.5`, gives an exact `DECIMAL` in Exasol, so the scan multiplies an exact dividend by the divisor's exact reciprocal: `n / 25` computes as `n * 0.04`. Such a division runs in Exasol SQL when the adapter does not know the dividend's `DECIMAL` type, or when Exasol's result would exceed 36 digits, where Exasol returns a `DOUBLE`. Every other division computes in double precision, as Exasol does. Over an integer of more than 15 digits or a `DECIMAL` with decimal places, its last digits can differ from native Exasol, see [Semantic differences](semantic-differences.md#results-computed-in-double).

Arithmetic operators and math functions run in the scan only over arguments whose number type the adapter knows. A call over other types, such as `ABS(flag)` over a `BOOLEAN` or `SQRT(d)` over a `DATE`, runs in Exasol SQL. The scan computes every integer or `DOUBLE` argument in the type Exasol gives it, so a column stored as an 8-bit integer or a 32-bit `float` computes as native Exasol does: `ABS(t)` over an 8-bit `t` holding -128 returns 128.

An expression whose scan SQL nests past 128 levels, or grows past 1 MiB, runs in Exasol SQL, and the scan still applies the other conditions of the `AND`.

A `CAST` to `INTERVAL`, `GEOMETRY`, `HASHTYPE`, or `TIMESTAMP WITH LOCAL TIME ZONE` runs in Exasol SQL. A cast that converts text by the session's NLS settings also does, see [Text and session settings](#text-and-session-settings).

`TO_DATE` and `TO_TIMESTAMP` run in the scan with a string-literal format built from `YYYY`, `MM`, and `DD` once each, in any letter case. `TO_TIMESTAMP` also accepts `HH24` and `MI`, then optionally `SS`, then optionally one `.FF3`, `.FF6`, or `.FF9`. The separators are `-` `/` `.` `,` `;` `:` `_` and space. Other formats run in Exasol SQL. From Exasol 2025, `.FF9` parses more than 6 fractional digits, see [`TIMESTAMP(9)` values](#timestamp9-values).

`INSTR` with a start position or an occurrence, and `LOCATE` with a start position, run in Exasol SQL. With two arguments they run in the scan.

`JSON_VALUE` runs in the scan when all of these hold:

- the document is text;
- the path is `$` followed by `.name`, `."name"`, and `[n]` steps, with no whitespace;
- there is no `RETURNING` clause, or it names `VARCHAR(n)` in UTF8 or `BOOLEAN`;
- `ON EMPTY` and `ON ERROR` are `NULL`, or `DEFAULT` with a literal of the returning type that fits it.

Any other form runs in Exasol SQL over the document column, among them `RETURNING DECIMAL`, `DOUBLE`, `DATE`, and `TIMESTAMP`, which convert by the session's NLS settings, and `ERROR ON EMPTY` or `ERROR ON ERROR`, which raise Exasol's own error.

### TIMESTAMP(9) values

The scan holds a value with at most 6 fractional digits in microseconds, which span Exasol's whole range. It holds a value with 7 to 9 digits in nanoseconds, which span only 1677-09-21 00:12:43.145224192 to 2262-04-11 23:47:16.854775807. Such a value is a `TIMESTAMP(9)` column, a literal with 7 to 9 significant fractional digits, or a `TO_TIMESTAMP` with `.FF9` from Exasol 2025. Every rule below returns native Exasol's result; it only decides whether the scan or Exasol SQL computes it. On Exasol 8, which declares every timestamp `TIMESTAMP(3)`, all of these run in the scan at 3 digits.

- **Comparisons:** a comparison, `IN`, `BETWEEN`, or join key between a nanosecond value and a `DATE` or coarser `TIMESTAMP` runs in the scan and compares exact nanosecond counts, so `0001-01-01` and `9999-12-31` compare as in Exasol. A literal inside the nanosecond span compares directly and still prunes files. A literal with at most 6 fractional digits outside the span, such as `TIMESTAMP '9999-12-31 00:00:00'`, also runs in the scan. A literal with 7 to 9 significant digits outside the span, such as `TIMESTAMP '2262-04-11 23:47:16.854775808'`, runs in Exasol SQL.
- **Branch forms:** a CASE result, `COALESCE`, `GREATEST`, or `LEAST` that mixes a nanosecond value with a `DATE` or coarser `TIMESTAMP` column or expression runs in Exasol SQL, because a coarser value outside the span has no nanosecond form. A `DATE` or `TIMESTAMP` literal inside the span keeps it in the scan, as in `COALESCE(ts_ns, TIMESTAMP '2020-01-01 00:00:00')`.
- **Date results:** `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, `ADD_MINUTES`, `ts_ns + n`, `ts_ns - n`, and a `.FF9` `TO_TIMESTAMP` produce a nanosecond value. A comparison, `IN`, or `BETWEEN` directly over one runs in the scan and compares the result's exact nanosecond count, as in `WHERE ADD_DAYS(ts_ns, 1) > ts`. Anywhere else, as a select item, a group key, or an argument of another function such as `YEAR(ADD_HOURS(ts_ns, 1))`, it runs in Exasol SQL.
- **`HOURS_BETWEEN`, `MINUTES_BETWEEN`, `SECONDS_BETWEEN`:** each argument counts in its own unit and runs in the scan, except a literal with 7 to 9 significant digits outside the span, which makes the call run in Exasol SQL.
- **`DATE_TRUNC`:** truncates the value's microseconds in the scan, so the result holds 6 digits, nested calls included.

Casting the nanosecond column to `TIMESTAMP(6)` keeps a branch form or a date result in the scan, also as a group key, and drops the digits below a microsecond, as in `GREATEST(CAST(ts_ns AS TIMESTAMP(6)), ts)` or `ADD_DAYS(CAST(ts_ns AS TIMESTAMP(6)), 1)`.

### Text and session settings

Exasol writes a DATE, TIMESTAMP, DOUBLE, or DECIMAL with a scale as text, and reads text as one of these types, by the session's NLS settings. The pushdown request does not carry them, so these conversions run in Exasol SQL:

- a CAST between text and one of these types, and `TO_DATE` or `TO_TIMESTAMP` without a format;
- text that meets one of these types in a comparison, `IN`, `LIKE`, `||`, a string function, `CASE`, `COALESCE`, `GREATEST`, or arithmetic;
- `SUM`, `AVG`, `STDDEV`, or `VARIANCE` over text or a BOOLEAN, which Exasol converts to a number. The aggregate runs in Exasol SQL instead of splitting into scan partials.

Integers and BOOLEAN convert to text in the scan, and an integer compared with a digits-only literal (`id = '3'`) stays in the scan unless the literal has more digits than the integer's precision. A BOOLEAN cast to DECIMAL or compared with a number runs in the scan as 1 or 0, except an `IN` list of numbers over a BOOLEAN, which runs in Exasol SQL. A CAST to `CHAR(n)` runs in Exasol SQL, because the scan does not blank-pad.

Such a condition runs in Exasol SQL on its own: the scan still applies the other conditions of the `AND`, and a broadcast join stays broadcast. A join key that converts this way rules its pair of tables out of the broadcast. File pruning still uses the conditions it can read, but the converted one prunes nothing. Write the literal in its type, or give the format:

| Runs in Exasol SQL | Runs in the scan |
|---|---|
| `d = '2024-01-02'` | `d = DATE '2024-01-02'` |
| `ts > '2024-01-01 00:00:00'` | `ts > TIMESTAMP '2024-01-01 00:00:00'` |
| `d LIKE '2024%'` | `d >= DATE '2024-01-01' AND d < DATE '2025-01-01'` |
| `TO_DATE(s)` | `TO_DATE(s, 'YYYY-MM-DD')` |
| `MAX(CAST(d AS VARCHAR(10)))` | `CAST(MAX(d) AS VARCHAR(10))` |

## Aggregation

When DataFusion can render the aggregates and group keys, each shard computes a partial aggregate and Exasol SQL merges them. Otherwise the scan only filters and projects, and Exasol SQL aggregates the scanned rows. `HAVING` always runs in Exasol SQL, over the merged aggregates.

| Capability group | Capabilities | Example |
|---|---|---|
| Single-group | `AGGREGATE_SINGLE_GROUP`, `FN_AGG_COUNT`, `FN_AGG_COUNT_STAR`, `FN_AGG_SUM`, `FN_AGG_MIN`, `FN_AGG_MAX`, `FN_AGG_COUNT_DISTINCT` | `SELECT COUNT(*), SUM(LENGTH(c)) FROM t` |
| Average | `FN_AGG_AVG` | `SELECT AVG(amt)` |
| Statistical | `FN_AGG_STDDEV`, `FN_AGG_STDDEV_POP`, `FN_AGG_STDDEV_SAMP`, `FN_AGG_VARIANCE`, `FN_AGG_VAR_POP`, `FN_AGG_VAR_SAMP` | `SELECT STDDEV(x)` |
| Group by | `AGGREGATE_GROUP_BY_COLUMN`, `AGGREGATE_GROUP_BY_EXPRESSION`, `AGGREGATE_GROUP_BY_TUPLE` | `SELECT k1, k2, SUM(v) GROUP BY k1, k2` |
| Having | `AGGREGATE_HAVING` | `... HAVING SUM(v) > 100` |

An aggregate argument can be a column or a scalar expression. Examples are `SUM(LENGTH(c))` and a
two-column binary arithmetic expression such as `SUM(price * discount)`. Statistical aggregates take
the partial path only for a bare-column argument.

A partial aggregate needs every partial column and group key in an exact type: the type the request states for a select item, a column, a CAST, or the type the running Exasol version gives an expression, such as DATE for a CASE, `COALESCE`, `GREATEST`, or `LEAST` over dates, and DOUBLE for one over a DOUBLE and other numbers. Otherwise the scan only filters and projects. For example, `LENGTH(MAX(UPPER(s)))` alone runs in Exasol SQL, and with `MAX(UPPER(s))` also selected it splits. A date-part key that is not selected, such as `GROUP BY YEAR(d)`, splits, as does a `DATE` plus or minus a number or a `TIMESTAMP` plus or minus a value of an integer type, such as `GROUP BY d + 1`, and another computed key, such as `GROUP BY qty * 2`, still needs a CAST. `GROUP BY COALESCE(d, DATE '2000-01-01')`, `GROUP BY qty > 5`, and `ROUND(SUM(COALESCE(price, 0)), 2)` over a DOUBLE `price` split too.

Each aggregate emits partial values instead of a final value:

- `COUNT` emits a partial count.
- `AVG` emits a sum and a count, not an average.
- Statistical aggregates emit a count, a mean, and a sum of squared deviations (M2), in double
  precision.
- A lone single-group `COUNT(DISTINCT col)` over a bare column emits each shard's distinct values,
  and Exasol's own `COUNT(DISTINCT)` counts them. Any other `COUNT(DISTINCT)` runs in Exasol SQL
  over the scanned rows.

Exasol SQL combines these partial values into the final result.

## Joins

| Capability group | Capabilities | Example |
|---|---|---|
| Inner equi-join | `JOIN`, `JOIN_TYPE_INNER`, `JOIN_CONDITION_EQUI` | `FROM a JOIN b ON a.id = b.id` |
| Left outer equi-join | `JOIN_TYPE_LEFT_OUTER` | `FROM a LEFT JOIN b ON a.id = b.id` |

The adapter picks one pair of the joined tables that a join key connects, and broadcasts the pair's smaller table, by file size after pruning, into every shard of the larger one. DataFusion joins them there. A table joined to itself counts as two tables. In a join of three or more tables, every other table keeps its own scan, and Exasol joins the scans in an `INNER JOIN ... ON` chain. A join with no pair to broadcast scans every table separately. [Left outer joins](#left-outer-joins) differ in which table is broadcast and in how Exasol joins the scans.

- A join key may be composite (`ON a.k1 = b.k1 AND a.k2 = b.k2`) or an expression over one side (`ON a.k = b.k + 1`).
- Every other `ON` condition of an inner join acts as a `WHERE` condition: it prunes files and filters its table's scan.
- The larger table's scan skips row groups outside the smaller table's join-key range. For a key of one plain column with at most 150 distinct values, it also skips row groups that hold none of them. A composite or expression key skips fewer row groups, and never reads more than separate scans would.

A pair is broadcast only when all of these hold:

- Its smaller table is at or below `JOIN_BROADCAST_MAX_BYTES` ([tuning](tuning.md)), and the scan can render its join keys.
- When Exasol processes the joined rows further, because it aggregates them (see below), joins a third table, or has a condition that runs in Exasol SQL, every smaller-table column Exasol reads is a `DECIMAL`, `DOUBLE`, `DATE`, `TIMESTAMP`, or `BOOLEAN`, or text that a top-level `WHERE` limits to literals (`col = 'x'` or `col IN ('x', 'y')`). The broadcast repeats these columns on every joined row, so a long text column would send more data than separate scans. `SUBSTR` does not help, because the scan emits only plain columns.
- In a two-table join where each shard sorts and limits its own rows (see below), every sort key is a projected column or a constant.

When several pairs qualify, the adapter prefers, in order: a smaller table with a filter of its own that the scan runs, a larger fact table, a smaller dimension table, and `FROM` order. If the scan cannot render the chosen pair, it takes the next one.

A filter or select-list item that the scan cannot compute runs in Exasol SQL over the broadcast scan, and the join stays broadcast. Exasol also aggregates, sorts, and applies the `LIMIT` over the joined rows, with two exceptions, both in a two-table broadcast join that leaves Exasol nothing to filter:

- Without aggregation, each shard sorts and limits its own rows.
- An aggregation that splits over one table ([Aggregation](#aggregation)) splits over the join too. Each shard joins its rows and computes the partial aggregate, so it emits one row per group, and Exasol SQL merges them and applies `HAVING`, `ORDER BY`, and `LIMIT`. The column rule above does not apply when every `GROUP BY` key is a smaller-table column, or the query has no `GROUP BY`, because a shard then emits at most one row per smaller-table row. With a group key of the larger table the rule applies, because there can be one group per joined row. A select list with a `COUNT(DISTINCT ...)` does not split over a join.

### Left outer joins

`a LEFT JOIN b` keeps every row of `a`, the left table, and fills the columns of `b`, the right table, with NULL where no row of `b` matches. The rules above apply, with these differences:

- The pair broadcasts the right table, whichever table is smaller. Only a shard that holds every row of the right table can tell that a left row has no match. So `fact LEFT JOIN dim` is broadcast when `dim` is at or below `JOIN_BROADCAST_MAX_BYTES`, and `dim LEFT JOIN fact` only when `fact` is. In the rules above, read "smaller table" as the right table.
- The whole `ON` condition of a `LEFT JOIN` stays in the join. A condition in it that reads only the right table, such as `b.status = 'F'` in `ON a.id = b.id AND b.status = 'F'`, also prunes the right table's files as a `WHERE` condition prunes, because a right row that fails it matches no row. When the right table keeps its own scan, that scan applies the condition too. The size judged against `JOIN_BROADCAST_MAX_BYTES` is the right table's size after this pruning. Exasol sends a filter in a subquery on the right table, `a LEFT JOIN (SELECT ... FROM b WHERE b.status = 'F') b ON a.id = b.id`, as such an `ON` condition.
- An `ON` condition that reads the left table prunes no files and filters no scan, because a left row it rejects is still returned, with NULLs.
- A `WHERE` condition on the right table prunes none of that table's files, because it must see the NULL-filled rows: `WHERE b.id IS NULL` returns the left rows without a match. In a broadcast pair the scan applies it after the join. Otherwise it runs in Exasol SQL. A `WHERE` condition on the left table prunes files and filters its scan as in an inner join.
- The scan of the left table skips no row groups by join key, because the join returns every left row.
- In a join of three or more tables that holds a `LEFT JOIN`, two tables are a pair only when one `JOIN` or `LEFT JOIN` joins exactly these two, such as `a` and `b` in `a LEFT JOIN b ON ... JOIN c ON ...` or `b` and `c` in `a JOIN (b LEFT JOIN c ON ...) ON ...`. Neither table may be in the right side of another `LEFT JOIN`.
- Exasol joins the scans as the query wrote the joins, each with its own `INNER JOIN` or `LEFT OUTER JOIN` and its own `ON`, instead of in an `INNER JOIN ... ON` chain.
- A right table without data files is not broadcast. The left table's rows are returned with NULLs.

When a `WHERE` condition rejects the NULL-filled rows, such as `WHERE b.name = 'x'`, Exasol sends the join as an inner join, and the adapter plans it as one.

## Handled by Exasol

The adapter does not advertise these capabilities, so Exasol evaluates them itself over the rows the scan returns. Results are correct, but a predicate that Exasol keeps prunes no files. A capability is unadvertised for one of three reasons: (a) it does not decompose into a partial/merge plan, (b) the scan lacks the session context it needs, or (c) DataFusion's result differs from Exasol's. Advertised capabilities that the adapter renders in Exasol SQL are described in the sections above.

| Capability | Example | Where it runs |
|---|---|---|
| Right and full outer, non-equi, and Cartesian joins (`JOIN_TYPE_RIGHT_OUTER`, `JOIN_TYPE_FULL_OUTER`, `JOIN_CONDITION_ALL`) | `FROM a FULL OUTER JOIN b ON a.id = b.id` | Usable via multi-table VS: Exasol pushes down each table separately, then joins the result sets |
| `REGEXP_LIKE`, `REGEXP_REPLACE`, `REGEXP_SUBSTR`, `REGEXP_INSTR`, `REGEXP_COUNT` | `WHERE name REGEXP_LIKE 'event-0[1-3]'` | Exasol evaluates them over the returned rows, because DataFusion's regex matching differs from Exasol's PCRE matching. The other `AND` conjuncts and the projection still push down, and an `OR` that contains one pushes no filter |
| `MEDIAN`, `APPROXIMATE_COUNT_DISTINCT` | `SELECT k, MEDIAN(v) FROM t GROUP BY k` | Not decomposable into partial/merge. Exasol computes on the returned rows |
| `LISTAGG` / `GROUP_CONCAT` | `LISTAGG(name)` | Exasol-side |
| `DBTIMEZONE`, `SESSIONTIMEZONE` | `SELECT SESSIONTIMEZONE FROM t` | Exasol evaluates them. The adapter cannot read the session zone, and `DBTIMEZONE` has no realistic filter use |
| Geospatial and session functions | — | Exasol evaluates them. No lakehouse type maps to GEOMETRY |

## Excluding a capability

The property `EXCLUDED_CAPABILITIES` withdraws advertised capabilities from one virtual schema. Exasol then evaluates each excluded construct itself over the rows the scan returns, as it does for the capabilities in the section above. The property takes a comma-separated list of capability names from the tables above. Use it to stop pushing a capability that misbehaves or runs slowly for a workload, with no new adapter release.

```sql
ALTER VIRTUAL SCHEMA my_vs SET EXCLUDED_CAPABILITIES = 'FN_PRED_LIKE';
```

After this statement, a `WHERE name LIKE 'event-1%'` predicate no longer reaches the scan, and a pushed-down query returns the same rows as before. The change applies from the next query, with no `REFRESH`. `SET EXCLUDED_CAPABILITIES = null` restores the full advertised set.

The exclusion subtracts the listed names and nothing else. The adapter does not withhold a capability because another one is excluded. Excluding `LIMIT` or `LIMIT_WITH_OFFSET` while an `ORDER_BY_*` capability stays advertised changes the result of `ORDER BY ... LIMIT n OFFSET m`. [Semantic differences](semantic-differences.md#order-by-with-limit-under-excluded_capabilities) describes the effect and its workaround. [Parameters](tuning.md) lists the accepted values.

`CREATE`, `REFRESH`, and `SET` reject a name the adapter does not advertise and suggest the nearest one, for example `invalid value 'FN_PRED_LIK' for 'EXCLUDED_CAPABILITIES': expected an advertised capability name (did you mean 'FN_PRED_LIKE'?)`. When an upgrade stops advertising a listed name, `REFRESH` and `SET` fail until a `SET` of `EXCLUDED_CAPABILITIES` removes that name, while queries keep working. Unset `EXCLUDED_CAPABILITIES` before you downgrade to an adapter version without the property, because that version rejects it as an unknown property on `REFRESH` and `SET`.
