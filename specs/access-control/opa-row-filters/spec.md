# Feature: OPA Row Filters

The adapter enforces the row filters that a Trino deployment keeps in Open Policy Agent (OPA). With the OPA permission check on and a row-filter address set, the adapter asks OPA for the row filters of each table a statement reads, with the input Trino sends, and applies them to every read of the table. A user sees only the rows the policy keeps, and a filter the adapter cannot read, parse, or apply refuses the query.

## Background

* `opa_row_filters_uri` is an optional field of the CONNECTION payload, the address Trino reads as `opa.policy.row-filters-uri`, such as `https://opa.internal:8181/v1/data/trino/rowFilters`. It takes effect only with `permission_check` set to `OPA_TRINO` (`access-control/opa-permission-check`). Absent or empty, no table is filtered.
* OPA answers HTTP 200 with `{"result": [...]}`, each element an object with a string `expression` and an optional string `identity`, and HTTP 200 with `{}` when the address names no decision.
* A row filter is a Trino SQL boolean expression over the table's columns. The adapter applies the Exasol form of each Trino construct and evaluates it as Exasol evaluates a WHERE clause, with Exasol's semantics, so a stored empty string or NaN reads as NULL (`pushdown-types/pushdown-planning-scan-empty-string`, `pushdown-types/pushdown-planning-scan-double-nan`).

## Scenarios

### Scenario: The adapter asks OPA for each table's row filters with Trino's input

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set, and a pushdown request of a user that `user_mapping` maps to `alice@corp.net` over the catalog table `Sales.EU.Orders`
* *WHEN* the statement first reads the table
* *THEN* the adapter SHALL POST `{"input": {"context": {"identity": {"user": "alice@corp.net", "groups": []}}, "action": {"operation": "GetRowFilters", "resource": {"table": {"catalogName": "<Trino catalog>", "schemaName": "sales.eu", "tableName": "orders"}}}}}` to `opa_row_filters_uri`, with the schema and table names lower-cased and no `columns` member
* *AND* it SHALL send that request once per table per statement on the virtual schema, a self-join and the branches of a `UNION ALL` included, before the `AccessCatalog` and `SelectFromColumns` requests that admit the table and before it reads the metadata of any table, and no answer SHALL outlive the statement
* *AND* each request SHALL carry the bearer token of the statement's one catalog session
* *AND* a virtual schema without `opa_row_filters_uri` SHALL send no `GetRowFilters` request

### Scenario: A row filter's columns join the table's SelectFromColumns column set

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set, a table with the declared columns `id`, `region`, and `secret`, and a row filter `secret = 'x'` for the querying user
* *WHEN* the user queries the table
* *THEN* the `SelectFromColumns` request of the table SHALL list, once each and in the table's declared order, the columns the request reads and the columns of every row filter of the table, so `SELECT id` sends `["id", "secret"]` and `SELECT COUNT(*)` sends `["secret"]`
* *AND* when the policy denies the user `secret`, every query over the table SHALL receive the denial of "A denial by OPA refuses the whole query" in `access-control/opa-permission-decisions`, which names the columns of that request

### Scenario: Row filters restrict the rows of every pushdown shape

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set, and a table whose row filter for the querying user is `region = 'EU'`
* *WHEN* the user queries the table as a row scan, `SELECT *`, a single-group aggregate, a grouped aggregate, `COUNT(DISTINCT)`, `DISTINCT`, top-N, `LIMIT`, a qualified fallback wrapper over a filter the adapter does not push down, an inner join, a left outer join with the table on either side, a self-join, or a `UNION ALL`
* *THEN* each query SHALL return what it returns over a native copy of the table that holds only the rows with `region = 'EU'`, with every aggregate, `DISTINCT`, `ORDER BY`, and `LIMIT` computed over those rows only
* *AND* in a left outer join, a row the filter drops SHALL be missing from its side before the join, so it yields no row on the preserved side and matches no row on the NULL-padded side
* *AND* a column that only a row filter reads SHALL NOT appear in the result
* *AND* the pushdown SQL that `EXPLAIN VIRTUAL` returns to the user SHALL hold the applied filter
* *AND* a row filter that keeps no row SHALL yield an empty result, and `SELECT COUNT(*)` SHALL return 0, with no error

### Scenario: Several row filters combine with AND, and an empty list restricts nothing

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set
* *WHEN* OPA answers the `GetRowFilters` request of a table with several elements
* *THEN* a query over the table SHALL return only the rows that every expression keeps
* *AND* when OPA answers `{"result": []}`, `{"result": null}`, or `{}`, the query SHALL return every row of the table, and its pushdown SQL SHALL be byte-identical to the SQL the same request yields without `opa_row_filters_uri`

### Scenario: The supported expressions filter as a WHERE clause does

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set, and a row filter built only from column references of numeric, string, boolean, date, and timestamp columns; string, exact numeric, approximate numeric, boolean, NULL, `DATE`, and `TIMESTAMP` literals; `=`, `<>`, `<`, `<=`, `>`, `>=`; `AND`, `OR`, `NOT`; `IN` and `NOT IN` lists; `BETWEEN` and `NOT BETWEEN`; `IS NULL` and `IS NOT NULL`; `LIKE` and `NOT LIKE`, with or without `ESCAPE`; `+`, `-`, `*`, `/`, `%`, and `||`; `CAST`; `CASE`; parentheses; `current_date`, `current_timestamp`, `localtimestamp`, `now()`, and `current_user`; and the functions `lower`, `upper`, `trim`, `ltrim`, `rtrim`, `length`, `substr`, `substring`, `replace`, `reverse`, `lpad`, `rpad`, `strpos`, `position`, `concat`, `abs`, `mod`, `coalesce`, `nullif`, `if`, `year`, `month`, `day`, `hour`, `minute`, `second`, `EXTRACT`, `date_add`, `date_diff`, `date_trunc`, and `regexp_like`
* *WHEN* the user queries the table
* *THEN* the query SHALL return the rows that `WHERE <Exasol form of the filter>` returns over a native copy of the table
* *AND* an identifier SHALL resolve to the declared column whose name matches without regard to letter case, quoted or not, so `SECRET = 'x'` and `"SECRET" = 'x'` filter on `secret`
* *AND* an exact numeric literal SHALL compare with a column of any numeric type, so `id = 1.0` keeps the row whose integer `id` is 1
* *AND* a date and a timestamp SHALL compare with each other
* *AND* a chain of 200 `OR` terms SHALL filter as the same `WHERE` clause does

### Scenario: Each Trino form runs as its Exasol form

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set, and a querying user that `user_mapping` maps to `alice@corp.net`
* *WHEN* a row filter uses a Trino form whose Exasol form differs
* *THEN* the adapter SHALL apply `x % y` and `mod(x, y)` as `MOD(x, y)`, `strpos(s, t)` and `position(t IN s)` as `INSTR(s, t)`, `substring(s FROM a FOR b)` as `SUBSTR(s, a, b)`, `trim(BOTH|LEADING|TRAILING c FROM s)` as `TRIM`, `LTRIM`, or `RTRIM(s, c)`, `concat(a, b, ...)` as `a || b || ...`, and `coalesce(a, b, ...)` and `if(c, a, b)` as `CASE`
* *AND* it SHALL apply `CAST(x AS varchar)` as `VARCHAR(2000000)`, `tinyint`, `smallint`, `integer`, and `bigint` as `DECIMAL(3,0)`, `DECIMAL(9,0)`, `DECIMAL(18,0)`, and `DECIMAL(36,0)`, and `real` and `double` as `DOUBLE PRECISION`
* *AND* it SHALL apply `x + INTERVAL 'n' unit` and `date_add('unit', n, x)` as `ADD_SECONDS`, `ADD_MINUTES`, `ADD_HOURS`, `ADD_DAYS`, `ADD_WEEKS`, `ADD_MONTHS`, or `ADD_YEARS(x, n)`, with `-` negating `n`, `date_diff('unit', a, b)` as `SECONDS_BETWEEN`, `MINUTES_BETWEEN`, `HOURS_BETWEEN`, or `DAYS_BETWEEN(b, a)`, and a `TIMESTAMP` literal with `UTC` or a fixed offset such as `+09:00` as the `TIMESTAMP` literal of its UTC wall clock
* *AND* it SHALL apply `current_user` as the string literal `'alice@corp.net'`, and `regexp_like(s, 'p')` as `s REGEXP_LIKE '(?s:.*)(?:p)(?s:.*)'`, so the pattern matches any part of the value, as in Trino
* *AND* `current_date`, `current_timestamp`, `localtimestamp`, and `now()` SHALL take the values they take in a `WHERE` clause of the same statement

### Scenario: A function the scan does not compute runs in the Exasol wrapper

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set
* *WHEN* a row filter applies `regexp_like`, or adds a number of seconds, months, or years to a date or timestamp
* *THEN* the pushdown SQL that `EXPLAIN VIRTUAL` returns SHALL apply that filter in Exasol over the scan's rows, with `REGEXP_LIKE`, `ADD_SECONDS`, `ADD_MONTHS`, or `ADD_YEARS`
* *AND* a row filter built only from forms the scan computes, such as `lower(region) = 'eu'`, SHALL be applied in the scan

### Scenario: A row filter the adapter cannot apply refuses the query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set
* *WHEN* a row filter of a table holds a function, cast type, interval, or other construct outside the supported list, such as `split_part`, `TRY_CAST`, a cast to `json`, `ILIKE`, an interval of a fractional number of days, or a subquery; a `regexp_like` pattern that is no string literal or no valid regular expression; a `date_add`, `date_diff`, or `date_trunc` unit that is no string literal or names an unsupported unit; a `TIMESTAMP` literal with a named time zone such as `Asia/Tokyo`; names no declared column, or a name that matches two declared columns without regard to letter case; references a column whose type is not numeric, string, boolean, date, or timestamp; compares operands that are not all numeric, all string, all boolean, or all date and timestamp, such as `id = 'x'` over an integer `id`; passes a function an argument of another kind than Trino takes, such as `lower(id)`; or does not parse as one expression
* *THEN* the adapter SHALL refuse the query before it reads the metadata of any table
* *AND* the error SHALL name the Exasol user, the table, and the construct or column at fault, and MUST NOT contain the whole filter expression

### Scenario: A row-filter answer the adapter cannot read refuses the query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set
* *WHEN* the row-filter address cannot be reached, stays silent, rejects the token, or answers a non-2xx status; or answers a 2xx body that is not a JSON object, whose `result` is neither an array nor null, or that holds an element that is not an object, lacks a string `expression`, or has an `identity` that is neither a string nor null
* *THEN* the adapter SHALL refuse the query and MUST NOT read the metadata of any table
* *AND* the error SHALL name the Exasol user, the table, `opa_row_filters_uri`, the HTTP status, if any, and the redacted answer body, if any
* *AND* no error or log line SHALL contain the CONNECTION's `token`, `client_id`, `client_secret`, `oauth2_server_uri`, or `scope`, or the session's bearer token, even when the answer body echoes them

### Scenario: A row filter that names another identity refuses the query

* *GIVEN* a virtual schema with `permission_check` set to `OPA_TRINO` and `opa_row_filters_uri` set, and a user that `user_mapping` maps to `alice@corp.net`
* *WHEN* an element of a table's `GetRowFilters` answer sets `identity`
* *THEN* an `identity` other than `alice@corp.net` SHALL refuse the query, with an error that names the table and states that the adapter applies a row filter only as the querying user
* *AND* an `identity` that is null or equal to `alice@corp.net` SHALL filter as the same element without `identity` does
