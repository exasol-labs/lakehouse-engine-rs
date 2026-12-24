[lakehouse-engine](../README.md) › [Docs](index.md) › Semantic differences

---

# Semantic differences from native Exasol

Some pushed-down queries return different rows or values than the same query on a native
Exasol table. Each difference on this page is a current compatibility gap that realistic data
can hit. [Capabilities](capabilities.md) says which forms of each function run in the scan.

## Case conversion of non-ASCII text

`UPPER`, `LOWER`, and `INITCAP` can return different text for non-ASCII characters. ASCII text
is not affected.

The difference comes from two case-mapping rules:

- Native Exasol maps each character to exactly one character. A character without a single-character mapping stays unchanged.
- The scan runs these functions in DataFusion, which applies Unicode full case mapping.

| Expression | Virtual schema | Native Exasol |
|---|---|---|
| `UPPER('straße')` | `STRASSE` | `STRAßE` |
| `LOWER('İ')` (Turkish dotted I) | `i̇` (two characters) | `i` |
| `INITCAP('ßa')` | `SSa` | `ßa` |

The difference also reaches results built on the converted text:

- `LENGTH(UPPER('ß'))` returns 2 instead of 1.
- A filter such as `WHERE UPPER(name) = 'STRAßE'` can return different rows.

## REPEAT with a negative count

`REPEAT(s, n)` with a negative `n` returns NULL. Native Exasol fails the query with
`negative numbers not allowed in function REPEAT`. A count between -0.5 and 0 rounds to 0 and
returns NULL in both.

## Guards under OR

A condition guards a call that fails on some rows, such as a division or `LN`, only when it sits
at the top level of the `WHERE` clause, joined by `AND`. Under `OR`, the scan evaluates the call for
every row, so a query that native Exasol answers can fail with `division by zero` or
`numeric value out of range`.

| Filter, over values that include 0 and -5 | Virtual schema | Native Exasol |
|---|---|---|
| `WHERE val <> 0 AND 1 / val > 0.5` | rows | rows |
| `WHERE val = 0 OR 1 / val > 0.5` | error | rows |
| `WHERE val <= 100 OR LN(val - 100) > 1` | error | rows |

**Workaround:** guard the call with `CASE`, which the scan evaluates only for the rows it selects:
`WHERE val <= 100 OR CASE WHEN val > 100 THEN LN(val - 100) END > 1`.

## Dates outside Exasol's DATE range

Iceberg, Delta, and Parquet can store dates outside Exasol's DATE range (0001-01-01 to
9999-12-31).

A query fails if the scan would hand such a date to Exasol. The error names the column and the
stored day count:

```
DATE value out of range in output column STORED_DATE: 100000000 days from 1970-01-01 lies outside Exasol's DATE range 0001-01-01 to 9999-12-31
```

For `MIN`, `MAX`, and `GROUP BY` the column name is the scan's internal name (`PARTIAL_max_0`,
`PARTIAL_min_0`, `GK_0`), not the column in your query.

**Workaround:** evaluate the date in the query, so the scan returns a value Exasol can hold and
every row is kept. Either replace out-of-range dates with `NULL` (or any value you choose):

```sql
SELECT ID,
       CASE WHEN STORED_DATE > DATE '9999-12-31' OR STORED_DATE < DATE '0001-01-01'
            THEN NULL ELSE STORED_DATE END AS STORED_DATE
FROM t;
```

or return the date as a day count, which has no range limit:

```sql
SELECT ID, DAYS_BETWEEN(STORED_DATE, DATE '1970-01-01') AS STORED_DAYS FROM t;
```

## Results computed in DOUBLE

The scan and native Exasol can round a `DOUBLE` calculation differently, so the last digits of
its result can differ. This applies where the scan computes in double precision:

- A division (`/`). A division of an integer or `DECIMAL` by a literal with no prime factor
  other than 2 and 5, such as `n / 4` or `n / 100`, is exact instead, where the scan knows the
  dividend's `DECIMAL` type and the quotient fits in 36 digits. Otherwise Exasol computes it.
- A `DECIMAL` or integer of more than 15 significant digits combined with a `DOUBLE`, as in
  `n + f` or `SQRT(ABS(n))`. The two convert it to a double by different routes.
- `STDDEV`, `VARIANCE`, `VAR_POP`, `VAR_SAMP`, `STDDEV_POP`, and `STDDEV_SAMP` over `DECIMAL`
  and integer columns, which native Exasol computes exactly. The difference grows when the
  values are large and close to each other.

Because of this, an exact comparison, a `GROUP BY`, or a `ROUND` or `TRUNC` on such a value can
also return different rows or values:

| Expression | Virtual schema | Native Exasol |
|---|---|---|
| `n / 3`, where the `DECIMAL(22,2)` `n` is 90071992547409.93 | `30023997515803.312` | `30023997515803.305` |
| `ROUND(x, 2)`, where the `DOUBLE` `x` is 1.005 | `1.0` | `1.01` |

A `DECIMAL` result is not affected: integer and `DECIMAL` arithmetic and the division by a
literal of only the factors 2 and 5 above are exact. An integer of at most 15 digits converts to
a double without loss. A `DECIMAL` of at most 15 significant digits, such as 0.1, may not, but
the scan and Exasol round it to the same double.

**Workaround:** set `EXCLUDED_CAPABILITIES = 'FN_FLOAT_DIV'` on the virtual schema, so Exasol
computes every division itself.

## ATAN2 of two zeros

`ATAN2(0, 0)` returns 0. Native Exasol fails the query with `invalid parameter value`. Any other
pair of arguments returns native Exasol's value.

## TO_DATE with a format

For one kind of input string the scan fails where native Exasol parses the value:

| Expression | Virtual schema | Native Exasol |
|---|---|---|
| `TO_DATE('2024-01-01 ', 'YYYY-MM-DD')` (trailing space) | error | `2024-01-01` |

## CAST of text to a shorter VARCHAR

The scan computes a cast of text to a `VARCHAR(n)` shorter than its source, or to an `ASCII` target, without Exasol's checks. Native Exasol fails on a value that does not fit, except that it cuts trailing spaces beyond `n` (`'ab   '` cast to `VARCHAR(3)` is `'ab '`). The scan keeps the whole value.

| Expression, over the values `'ab'`, `'ab   '`, `'cd'` | Virtual schema | Native Exasol |
|---|---|---|
| `WHERE CAST(val AS VARCHAR(3)) = 'ab '` | no rows | 1 row |
| `SELECT CAST(val AS VARCHAR(3))` | right-truncation error | `'ab '` |
| `WHERE CAST(val \|\| 'abcdefghij' AS VARCHAR(5)) IS NOT NULL` | returns rows | right-truncation error |
| `WHERE CAST(val \|\| 'é' AS VARCHAR(10) ASCII) IS NOT NULL` | returns rows | error |

## Timestamp limits of the scan

### Timestamp columns compared on Exasol 8

Exasol 8 declares every timestamp column `TIMESTAMP(3)`, and native Exasol compares the declared
millisecond values. The scan compares a microsecond or nanosecond source column at all of its digits, so two
values that differ only below the millisecond compare as different.

### Timestamps before 1970 narrowed to fewer fractional digits

When the scan narrows a timestamp to fewer fractional digits, it drops the extra digits toward
1970, while native Exasol rounds down. The two differ only for a value before 1970 whose digits go
beyond the target precision: `CAST(TIMESTAMP '1969-12-31 23:59:59.999999' AS TIMESTAMP(3))` returns
`1970-01-01 00:00:00.000`, and native Exasol returns `1969-12-31 23:59:59.999`. This covers a CAST
to a TIMESTAMP with fewer digits, `ADD_DAYS` and its siblings, `ts + n` and `ts - n`, and a CASE, `GREATEST`, or `LEAST`
over timestamps of different precisions. On Exasol 8, which declares a microsecond column as
`TIMESTAMP(3)`, it also covers `HOURS_BETWEEN`, `MINUTES_BETWEEN`, and `SECONDS_BETWEEN` over such
a column, whose result can then differ by 1 millisecond.

**Workaround:** exclude the function's capability, for example
`EXCLUDED_CAPABILITIES = 'FN_SECONDS_BETWEEN'`, so Exasol computes it itself.

### Dates read as TIMESTAMP(9)

A `timestamp_ns` column can hold the midnights from 1677-09-22 to 2262-04-11. A query fails when it reads
or filters such a column and an older data file stores it as a `date` outside that range, such as
`9999-12-31`. This covers an Iceberg column promoted from `date` to `timestamp_ns`, and a direct-storage
directory that mixes `date` and nanosecond timestamp files. When the Iceberg table's manifests were rewritten after the
promotion, every query that reads such a manifest fails, even one that does not select the column.

**Workaround:** rewrite the affected files with a date inside the range or `NULL`.

### Dates before 1582-10-15

Before 1582-10-15, native Exasol uses the Julian calendar and the scan the proleptic Gregorian
calendar. A result the scan computes can differ when its span crosses a leap day only the Julian
calendar has, or 1582-10-15. This covers `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, and `ADD_MINUTES`,
a number of days added to or subtracted from a date with `+` or `-`, `DAYS_BETWEEN`,
`HOURS_BETWEEN`, `MINUTES_BETWEEN`, `SECONDS_BETWEEN`, and `WEEK`. For example,
`ADD_DAYS(d, 1)` with `d` = 1000-02-28 returns `1000-03-01` instead of `1000-02-29`.

## JSON_VALUE without a DEFAULT ON ERROR

The scan reads a document only until no `JSON_VALUE` path over it can select another item, and it takes only the first member of each name in an object. Native Exasol reads and checks the whole document, and reads repeated members as several items. So a document that is broken after the selected value, or that repeats a member the path selects, can give a value where Exasol takes the `ON ERROR` behavior, or the reverse.

A `DEFAULT ... ON ERROR` clause on any `JSON_VALUE` call over the document, anywhere in the query, makes the scan read and check the whole document for every call over it, in the select list, the filter, the grouping, and the aggregates alike. The results then match native Exasol. Exasol sends `NULL ON ERROR` also when the clause is absent, and it sends `DEFAULT NULL ON ERROR` and `DEFAULT '' ON ERROR` as `NULL ON ERROR`, so none of these three asks for the whole read.

| Expression | Virtual schema | Native Exasol |
|---|---|---|
| `JSON_VALUE('{"a":1} x', '$.a')` | `'1'` | `NULL` (`ON ERROR`) |
| `JSON_VALUE('{"a":1,"a":2}', '$.a')` | `'1'` | `NULL` (`ON ERROR`) |
| `JSON_VALUE('{"a":{"c":2},"a":{"b":1}}', '$.a.b')` | `NULL` (`ON EMPTY`) | `'1'` |
| `JSON_VALUE('nul', '$.a' DEFAULT 'E' ON EMPTY)` | `'E'` (`ON EMPTY`) | `NULL` (`ON ERROR`) |

## ORDER BY with LIMIT under `EXCLUDED_CAPABILITIES`

When `EXCLUDED_CAPABILITIES` lists `LIMIT` or `LIMIT_WITH_OFFSET` while an `ORDER_BY_*` capability stays advertised, `ORDER BY ... LIMIT n OFFSET m` returns the first n rows and ignores the offset. `ORDER BY id LIMIT 5 OFFSET 3` over the ids 1 to 20 returns 1 to 5 instead of 4 to 8 (observed on Exasol 2026.2.0-nano.3). Advertising all three capabilities, or none, returns 4 to 8. Exasol documents ORDER BY as a known limit of virtual schemas, see the [virtual schema limitations](https://docs.exasol.com/db/latest/database_concepts/virtual_schema/user_guide.htm#Virtualschemalimitations).

**Workaround:** exclude `ORDER_BY_COLUMN` and `ORDER_BY_EXPRESSION` together with `LIMIT` or `LIMIT_WITH_OFFSET`, so Exasol sorts and limits the rows itself:

```sql
ALTER VIRTUAL SCHEMA my_vs SET EXCLUDED_CAPABILITIES = 'LIMIT, LIMIT_WITH_OFFSET, ORDER_BY_COLUMN, ORDER_BY_EXPRESSION';
```

## LIKE under a changed DEFAULT_LIKE_ESCAPE_CHARACTER

A `LIKE` without `ESCAPE` uses the session's `DEFAULT_LIKE_ESCAPE_CHARACTER`, which is `\` unless `ALTER SESSION` or `ALTER SYSTEM` changes it. Exasol does not send that setting to the adapter, so the scan and file pruning always escape with `\`. After `ALTER SESSION SET DEFAULT_LIKE_ESCAPE_CHARACTER = '!'`, `WHERE name LIKE 'x!_%'` matches `x_1` natively but not through the virtual schema.

**Workaround:** write the escape explicitly. `WHERE name LIKE 'x!_%' ESCAPE '!'` returns the native rows under any session default.

## Clock functions and TIMESTAMP WITH LOCAL TIME ZONE literals

The adapter folds `CURRENT_DATE`, `CURRENT_TIMESTAMP`, and `LOCALTIMESTAMP` in the zone of the `SESSION_TIME_ZONE` property, or in `DBTIMEZONE` when it is unset, because no adapter request carries `SESSIONTIMEZONE`. A comparison with a `TIMESTAMP WITH LOCAL TIME ZONE` literal compares in the same zone. In a session whose `SESSIONTIMEZONE` differs from that folding zone:

- `CURRENT_DATE`, and on Exasol 2025 a projected `LOCALTIMESTAMP`, return the folding zone's date and time.
- `ts < CURRENT_TIMESTAMP`, `ts > ADD_HOURS(CURRENT_TIMESTAMP, -1)`, and `ts > CAST(TIMESTAMP '2024-03-01 10:00:00' AS TIMESTAMP WITH LOCAL TIME ZONE)` compare `ts` with the instant's wall-clock time in the folding zone. Native Exasol compares in the session zone.
- A projected `CURRENT_TIMESTAMP`, a projected `TIMESTAMP WITH LOCAL TIME ZONE` literal, and on Exasol 8 a projected `LOCALTIMESTAMP` still show the session's own value.

For example, with `DBTIMEZONE` `EUROPE/BERLIN`, no `SESSION_TIME_ZONE`, and `ALTER SESSION SET TIME_ZONE = 'ASIA/TOKYO'`, `SELECT CURRENT_DATE FROM t` at 15:30 UTC returns the Berlin date, one day before the Tokyo date native Exasol returns.

Other differences of the folded values:

- A folded value comes from the clock of the node that plans the statement, read once when the adapter plans it, not from Exasol's statement clock. It differs from a native value of the same statement by the planning time and any clock skew between the nodes.
- Exasol itself folds an expression over a clock function, such as `CURRENT_DATE - 7`, in the session zone before the adapter sees it. In one query, `CURRENT_DATE - 7` and a bare `CURRENT_DATE` can therefore come from two zones.
- Every clock function of a statement over one virtual schema folds from one reading. A statement over two virtual schemas can fold two readings.

**Workaround:** set `SESSION_TIME_ZONE` to the zone your sessions use, `ALTER VIRTUAL SCHEMA my_vs SET SESSION_TIME_ZONE = 'ASIA/TOKYO'`. To evaluate the clock functions and the literals in each session's own zone, at the cost of file pruning, exclude them:

```sql
ALTER VIRTUAL SCHEMA my_vs SET EXCLUDED_CAPABILITIES = 'FN_CURRENT_DATE, FN_CURRENT_TIMESTAMP, FN_LOCALTIMESTAMP, LITERAL_TIMESTAMP_UTC';
```
