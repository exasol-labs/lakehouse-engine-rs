# Feature: Format-Neutral Pushdown Resolution

Plans every pushdown request shape the same way for every table format. A table's format supplies its active file list, table root, name mapping, and storage, its column notes supply its logical schema, partition columns, and refused columns, and the rest of the pipeline names no format. A single-table scan, each leg of a broadcast join, and every aggregate shape therefore reach a Delta table by the same route as an Iceberg table.

## Background

* A table's file list comes from its format's own metadata: Iceberg metadata and manifests, the Delta log, a Glue partition list, or a Parquet directory listing. Pushdown SQL shape (projection, filter, LIMIT, ORDER BY, aggregate decomposition, join eligibility) is decided from the request's SQL alone, and only file resolution differs per format.
* `file-planning/pushdown-statement-state` states what the pushdown requests of one statement share.
* The `storage` value of the generated SQL and of each serialized per-shard scan spec is the tagged wrapper of `storage-access/scan-spec-credential-reference`.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: Every pushdown request shape plans each table from its file list and its column notes

* *GIVEN* four pushdown requests over the SAME virtual schema, a single-table projection scan, a
  single-table aggregate, a grouped aggregate, and a broadcast inner equi-join with two legs
* *WHEN* the adapter plans each request
* *THEN* the adapter SHALL take each table's file list, table root, name mapping, and effective
  storage from the table's format, and each table's logical schema, partition columns, and refused
  columns from that table's column notes (`vs-adapter/column-source-notes`), for every table format
* *AND* the adapter SHALL apply that rule to EVERY leg of the join, so a join leg and a single-table
  scan resolve identically
* *AND* the adapter MUST NOT gate any request shape on the table format or the catalog kind, so
  enabling a format enables every shape at once and a shape that fails does so as a defect rather than
  as a refusal. The one exception is the permission check of `vs-adapter/lakekeeper-permission-check`
  and `vs-adapter/opa-permission-check`, which refuses every shape alike while the CONNECTION payload
  sets `permission_check` under any catalog kind other than Iceberg REST
* *AND* the SQL the adapter generates for each request SHALL be decided from the request alone, so the
  same request over an Iceberg table and over a Delta table with the same columns yields the same
  pushdown decisions
<!-- /DELTA:CHANGED -->
