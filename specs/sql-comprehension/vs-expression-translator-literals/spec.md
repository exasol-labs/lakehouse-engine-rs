# Feature: VS Expression Translator, Literals

Extends the VS expression translator (`sql-comprehension/vs-expression-translator`) with the literal-node rendering rules for string, numeric, boolean, null, date, and timestamp literals. The timestamp rules keep literal types aligned with the engine's microsecond-typed columns.

## Background

* The scan holds a timestamp column with at most 6 fractional digits as `Timestamp(Microsecond, ...)` or coarser, and one with more as `Timestamp(Nanosecond, ...)`. The DataFusion dialect renders timestamp literals through `arrow_cast(<value>, 'Timestamp(<unit>, ...)')`, because DataFusion parses a bare `TIMESTAMP '...'` as `Timestamp(Nanosecond)`.
* `arrow_cast` is DataFusion-only, and Exasol rejects it with `function or script ARROW_CAST not found` (SQL code 42000). The Exasol dialect renders the bare `TIMESTAMP '<value>'` literal instead, since Exasol re-parses a literal it sent itself.
* Exasol's wire node type for a UTC timestamp literal is `literal_timestamputc`. The capability name is `LITERAL_TIMESTAMP_UTC`.
* Exasol's `TIMESTAMP` literal has no offset field, so the Exasol dialect never appends `+00:00`. The wire value is already UTC-normalized, and Iceberg `timestamptz` maps to plain Exasol `TIMESTAMP`.
* Exasol reads the naive side of a `TIMESTAMP` versus `TIMESTAMP WITH LOCAL TIME ZONE` comparison as session-local. A bare UTC literal compared against a plain `TIMESTAMP` column therefore gives a wrong result, so the Exasol dialect converts it with `CONVERT_TZ` into the session zone.
* Exasol sends a `literal_bool` value as a JSON boolean and every other literal value as a JSON string. It sends a NULL of any type, `CAST(NULL AS <type>)` and `''` included, as `literal_null`, which carries no value. This was measured on 2026.2.0.

## Scenarios

### Scenario: Literal nodes translate to SQL literal forms

* *GIVEN* a VS expression node of type `literal_string`, `literal_exactnumeric`, `literal_double`, `literal_bool`, `literal_null`, `literal_date`, `literal_timestamp`, `literal_timestamp_utc` (an accepted alias), or `literal_timestamputc` (Exasol's wire spelling)
* *WHEN* the translator renders the node
* *THEN* the translator SHALL return the corresponding SQL literal:
  `literal_string` → single-quoted string with internal single-quotes escaped by doubling;
  `literal_exactnumeric` → bare numeric value;
  `literal_double` → bare numeric value in the Exasol dialect, and `CAST('<value>' AS DOUBLE)` in the DataFusion dialect, because the scan reads a bare numeric literal as DECIMAL (`scan-types/scan-numeric-typing`);
  `literal_bool` → `TRUE` or `FALSE`;
  `literal_null` → `NULL`;
  `literal_date` → `DATE 'YYYY-MM-DD'`
* *AND* in the DataFusion dialect `literal_timestamp` SHALL render as `arrow_cast('YYYY-MM-DD HH:MI:SS', 'Timestamp(Microsecond, None)')`, or with `Timestamp(Nanosecond, None)` when its value has more than 6 significant fractional digits or when it compares with a nanosecond operand inside 1677-09-21 to 2262-04-11 (`pushdown-types/pushdown-planning-timestamp-literal-precision`), and `literal_timestamp_utc` SHALL render as `arrow_cast('YYYY-MM-DD HH:MI:SS+00:00', 'Timestamp(Microsecond, Some("UTC"))')`, never as a bare `TIMESTAMP '…'`, which DataFusion types as nanoseconds
* *AND* in the DataFusion dialect `literal_timestamputc` SHALL decline, because its comparison depends on the session zone; a comparison with it reaches the scan only as the plain timestamp literal that `pushdown/pushdown-planning-clock-functions` puts in its place
* *AND* in the Exasol dialect `literal_timestamp` SHALL render as bare `TIMESTAMP '<value>'`, and `literal_timestamp_utc` and `literal_timestamputc` SHALL render as `CAST(CONVERT_TZ(TIMESTAMP '<value>', 'UTC', SESSIONTIMEZONE) AS TIMESTAMP WITH LOCAL TIME ZONE)`, so Exasol shows the UTC value in the caller's session zone and a projected literal returns the session's native value, and MUST NOT render `arrow_cast`, which Exasol rejects
* *AND* the translator SHALL single-quote the timestamp value and escape internal single-quotes by doubling, exactly as for `literal_string`, so no literal value produces an SQL injection vector

### Scenario: Plain timestamp literals render as bare Exasol TIMESTAMP literals in the Exasol dialect

* *GIVEN* a VS expression node of type `literal_timestamp` (the plain, non-TSTZ timestamp literal, `literal_timestamp_utc`/`literal_timestamputc` are TSTZ literals, covered by the preceding scenario's `CAST(CONVERT_TZ(...) AS TIMESTAMP WITH LOCAL TIME ZONE)` rendering, not by this one)
* *WHEN* `render_expression_exasol` processes the node
* *THEN* the translator SHALL return `TIMESTAMP '<value>'` with the value single-quoted and internal single-quotes escaped by doubling, exactly as for `literal_string`, and the fragment MUST NOT contain `arrow_cast`, which Exasol rejects with `function or script ARROW_CAST not found` (SQL code 42000)

### Scenario: A literal whose value is not of its type fails the request

* *GIVEN* a `literal_bool` node whose `value` is absent, JSON `null`, or not a JSON boolean, or any other literal node but `literal_null` whose `value` is absent, JSON `null`, or not a JSON string
* *WHEN* the adapter parses the pushdown request
* *THEN* the adapter SHALL fail the query with an error that names the node's `value` field
* *AND* the adapter MUST NOT read such a value as NULL, as FALSE, or as any other default
* *AND* this state SHALL be unreachable for a request Exasol sends (Background)

### Scenario: Far-future timestamp literals survive DataFusion optimization against a microsecond column

* *GIVEN* a `literal_timestamp` or `literal_timestamp_utc` node whose value is a far-future instant outside the `Timestamp(Nanosecond)` range, for example `9999-12-31 23:59:59`, above the nanosecond maximum `2262-04-11T23:47:16`
* *AND* a DataFusion table whose comparison column is typed `Timestamp(Microsecond, None)` for `literal_timestamp`, or `Timestamp(Microsecond, Some("UTC"))` for `literal_timestamp_utc`
* *WHEN* the fragment rendered by `render_expression` is placed in a predicate or CASE branch against that column and the query is driven through DataFusion's `simplify_expressions` optimizer rule
* *THEN* the optimizer SHALL complete without a `Cast error: Overflow converting … to Nanosecond`
* *AND* the rendered fragment MUST NOT introduce a `Timestamp(Nanosecond)` intermediate during type unification with the microsecond column
* *AND* this scenario SHALL remain scoped to the DataFusion dialect, because the overflow arises inside DataFusion's optimizer and no equivalent hazard exists for an Exasol-parsed `TIMESTAMP '<value>'` literal, whose range covers the value Exasol itself sent
