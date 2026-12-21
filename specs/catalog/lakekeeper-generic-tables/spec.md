# Feature: Lakekeeper Generic Tables

A virtual schema over a Lakekeeper catalog exposes the catalog's Delta and Parquet generic tables, and each generic table of another format as a file table, beside its Iceberg tables when its `CATALOG_KIND` is `LAKEKEEPER`. Lakekeeper catalogs a generic table's name, format, and base location, and the adapter reads its columns and rows from the files under that location with the credentials Lakekeeper vends for the table.

## Background

* Lakekeeper serves generic tables under `/lakekeeper/v1/{prefix}/namespaces/{namespace}/generic-tables` (list, paginated by `pageToken` and `next-page-token`) and `.../generic-tables/{table}` (load), where `{prefix}` is the Iceberg REST catalog prefix. A load answers `table.format`, `table.base-location`, `table.doc`, and, when the request sends `X-Iceberg-Access-Delegation: vended-credentials`, `storage-credentials`. The `schema` field is informational, and Lakekeeper validates it against no data file.
* Lakekeeper serves that API beside the catalog, not under it: the adapter takes its base from the CONNECTION's catalog URI with the trailing `/catalog` replaced by `/lakekeeper`, under the origin rule of the permission check's management URL (`access-control/lakekeeper-permission-check`), and `{prefix}` from the session's `/v1/config` prefix.
* Generic tables and Iceberg tables share one identifier space in a namespace, so a name never denotes both.
* The `LAKEKEEPER` catalog kind (`catalog/catalog-kind-selection`) is the Iceberg REST kind plus generic tables: its Iceberg tables, CONNECTION, catalog session, and `CATALOG_PREFIX` follow every Iceberg REST rule. The Iceberg REST kind lists no generic table.
* A generic table's `format` is compared without regard to case: `delta` is planned as a Delta table (`delta/delta-table-planning`), `parquet` as a directory of Parquet files under `base-location` (`direct-storage/parquet-directory-seam`), and any other format except `iceberg` as a file table (`catalog/lakekeeper-file-tables`).
* The adapter reads a generic table's files only with the credential Lakekeeper vends for it, terminated through the shared vended-storage policy (`storage-access/pushdown-planning-cloud-credentials-vended-storage`), never with the CONNECTION's static or assumed-role storage keys.

## Scenarios

### Scenario: The Iceberg REST kind sends no generic-table request

* *GIVEN* a virtual schema whose `CATALOG_KIND` is absent, over a Lakekeeper namespace that holds Iceberg tables and generic tables
* *WHEN* the adapter handles a `createVirtualSchema`, `refresh`, `setProperties`, or `pushdown` request
* *THEN* the adapter MUST NOT send any request to a `/lakekeeper/v1/` path
* *AND* the response SHALL list the namespace's Iceberg tables only, and the catalog requests, the response, and the pushdown SQL SHALL be byte-identical to those the adapter produces without this feature

### Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files

* *GIVEN* a `LAKEKEEPER` virtual schema whose CONNECTION sets `use_vended_credentials`, over a Lakekeeper namespace that holds an Iceberg table, a Delta generic table with a partition column and `name` column mapping, a Parquet generic table whose `base-location` holds Hive-partitioned files, and, in a child namespace, a Delta generic table whose format Lakekeeper reports as `Delta`
* *WHEN* `createVirtualSchema` completes
* *THEN* the response SHALL list the Iceberg table and all three generic tables, each generic table named by the rule that names an Iceberg table (`vs-adapter/create-virtual-schema`), and `TABLE_INCLUDE` and `TABLE_EXCLUDE` SHALL hide a generic table as they hide an Iceberg table
* *AND* the adapter SHALL list the generic tables of the configured namespace and of each descendant namespace that the Iceberg enumeration descends into, following every `next-page-token`, and SHALL load each exposed generic table once, with `X-Iceberg-Access-Delegation: vended-credentials`, after the Iceberg tables, keeping at most `METADATA_READ_CONCURRENCY` generic-table loads, Delta log reads, and Parquet footer reads in flight together, where one Delta table's log read counts as one read and itself sends at most `METADATA_READ_CONCURRENCY` storage requests at once
* *AND* a Delta generic table's columns, partition columns, column-mapping binding keys, and refusals SHALL come from the schema, `partitionColumns`, and `delta.columnMapping.mode` configuration of the current version of its Delta log, declared as a Unity Catalog Delta table's `type_json` columns are declared (`unity-catalog/unity-catalog-create-virtual-schema-delta-columns`)
* *AND* a Parquet generic table's columns and partition columns SHALL come from the shared directory seam over its `base-location`, under the virtual schema's `MERGE_SCHEMA` and `HIVE_PARTITIONING` values, as a direct-storage table's do (`direct-storage/direct-storage-table-discovery`)
* *AND* the adapter MUST NOT read a generic table's `schema` or `statistics` field
* *AND* each generic table's identifier note SHALL be `{"name": <dotted catalog identifier>, "format": <format>}`, where `<format>` is `delta` or `parquet` in lowercase, and each Iceberg table's note SHALL stay `{"name": <dotted catalog identifier>}`

### Scenario: A generic table the adapter cannot read is skipped with its reason

* *GIVEN* a `LAKEKEEPER` virtual schema over a Lakekeeper namespace that holds an Iceberg table, a Delta generic table, a generic table that reports no format, a generic table of format `iceberg`, and a Parquet generic table whose `base-location` holds no data file
* *WHEN* `createVirtualSchema` completes, once through a CONNECTION that sets `use_vended_credentials` and once through one that does not
* *THEN* with vending, the table without a format SHALL be absent from the response and recorded in `SKIPPED_TABLES` with the reason `generic table reports no format`, and the `iceberg` table with the reason `generic table format 'iceberg' is not readable as a generic table; register it as an Iceberg table`, and the adapter MUST NOT load either
* *AND* with vending, the empty Parquet generic table SHALL be absent from the response and recorded with the reason `holds no data file`, as an empty direct-storage directory is
* *AND* without vending, every generic table SHALL be absent from the response and recorded in `SKIPPED_TABLES` with the reason `generic tables need use_vended_credentials in the CONNECTION`, the Iceberg table SHALL be listed, and the adapter MUST NOT load any generic table or read its files
* *AND* the adapter SHALL write one warning line per skipped generic table, per `vs-properties/create-virtual-schema-adapter-notes`

### Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request

* *GIVEN* a `LAKEKEEPER` virtual schema and vending, over a namespace whose listing names a Delta, a Parquet, or a file generic table
* *WHEN* `createVirtualSchema`, `refresh`, or `setProperties` loads that table and reads its files
* *THEN* the table SHALL be skipped and recorded in `SKIPPED_TABLES` with its reason when the generic-table load answers HTTP 404 (reason `catalog reported it is not a loadable generic table`) or HTTP 403 (the redacted refusal), when the load vends no credential whose `prefix` covers `base-location`, or when `base-location` is absent, empty, or of a URI scheme the vended-storage policy selects no backend for, because each is a fault of that table alone and one such table MUST NOT block the virtual schema
* *AND* a Delta table whose current snapshot `delta_kernel` refuses to load, such as one whose protocol lists an unrecognized or kernel-rejected reader feature, a reader version outside 1 to 3, or `catalogManaged` or `catalogOwned-preview`, which need a catalog commit lookup Lakekeeper does not offer, SHALL be skipped with the reason `Delta log cannot be read: <kernel error>`
* *AND* the request SHALL fail with an error naming the table and its `base-location` when the load answers any other non-2xx status or no answer, when a Delta table's log cannot be read from storage, or when a Parquet footer cannot be read, because these failures signal a catalog or storage fault that skipping would hide behind a partial schema
* *AND* a Delta table whose snapshot loads and whose reader features the allow-list gate of `delta/delta-reader-feature-gating` refuses SHALL be listed, and its queries SHALL fail at pushdown, as for a Unity Catalog Delta table
* *AND* no error or skip reason SHALL contain a vended or static credential value

### Scenario: A catalog without the generic-table API fails the request

* *GIVEN* a virtual schema with `CATALOG_KIND = 'LAKEKEEPER'` over a catalog whose URI does not end in `/catalog`, whose `/v1/config` answers no prefix, or that answers the generic-table listing of a listed namespace with HTTP 404, 405, or another non-2xx status after the retries of `catalog/catalog-http-resilience`, such as a non-Lakekeeper catalog or a Lakekeeper release without generic tables
* *WHEN* the adapter handles a `createVirtualSchema`, `refresh`, or `setProperties` request
* *THEN* for a URI without the `/catalog` suffix the request, a `pushdown` included, SHALL fail before any catalog request with an error that names the URI and states that the `LAKEKEEPER` catalog kind needs a catalog URI ending in `/catalog`
* *AND* for an absent prefix the request SHALL fail with an error that states that the catalog's `/v1/config` names no warehouse prefix, which a Lakekeeper catalog always does
* *AND* for a non-2xx listing the request SHALL fail with an error that names the listing URL, the HTTP status, and the redacted answer body, and states that the `LAKEKEEPER` catalog kind needs a Lakekeeper catalog that serves the generic-table API
* *AND* the adapter MUST NOT return a partial table list, and no error SHALL contain a credential value

### Scenario: A Delta generic table returns the rows of its current version under every pushdown shape

* *GIVEN* a `LAKEKEEPER` virtual schema and vending, over a Delta generic table whose log holds a removed file, a deletion vector, a partition column with a NULL value, and `name` column mapping, and over an Iceberg table of the same namespace
* *WHEN* queries read the Delta generic table as a row scan, a filtered top-N, a grouped aggregate, a COUNT(DISTINCT), and an inner join with the Iceberg table
* *THEN* each query SHALL return the rows that a native Exasol table holding the Delta table's current version returns
* *AND* the pushdown SHALL plan the table as `delta/delta-table-planning` plans a Delta table, with its reader-feature gate (`delta/delta-reader-feature-gating`) and its declaration checks (`delta/delta-table-planning-declaration-checks`), and with no catalog-managed commit lookup
* *AND* the pushdown SHALL load the table once per statement through `GET .../generic-tables/{table}` with `X-Iceberg-Access-Delegation: vended-credentials`, and MUST NOT send an Iceberg `loadTable` for it

### Scenario: A Parquet generic table returns its directory's rows with partition values

* *GIVEN* a `LAKEKEEPER` virtual schema and vending, over a Parquet generic table whose `base-location` holds Hive-partitioned Parquet files at more than one depth
* *WHEN* a query filters on the partition column and another query reads every row
* *THEN* each query SHALL return the rows that a native Exasol table holding the directory's files returns, partition values included
* *AND* the pushdown SHALL plan the table as `direct-storage/direct-storage-table-planning` plans a directory, over the file list `direct-storage/parquet-directory-seam-file-listing` gives, and prune its files by partition value

### Scenario: A generic table is read only with the credential Lakekeeper vends for it

* *GIVEN* a `LAKEKEEPER` virtual schema and vending over a Delta, a Parquet, and a file generic table, and a CONNECTION that also supplies static storage keys
* *WHEN* a query reads each table
* *THEN* the adapter SHALL read the table's log, footers, and listing, and the scan its data files, and sign a file table's `FILE_URL`s, with the vended credential whose `prefix` covers the table's `base-location`, sealed into the scan spec per `storage-access/scan-spec-credential-reference`
* *AND* when the load answers no storage credential covering `base-location`, such as under a storage profile that offers only remote signing, the query SHALL fail with an error naming the table and its location, and MUST NOT fall back to the CONNECTION's static keys
* *AND* a `base-location` with an absent or empty value, or a URI scheme the vended-storage policy does not select a backend for, SHALL fail the query with an error naming the table and the location
* *AND* when the CONNECTION no longer sets `use_vended_credentials`, a query on a generic table SHALL fail before any catalog request with an error naming the table and stating that generic tables need `use_vended_credentials` in the CONNECTION
* *AND* no error on this path SHALL contain a vended or static credential value

### Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint

* *GIVEN* a virtual table of a `LAKEKEEPER` virtual schema whose identifier note carries a `format` member other than `iceberg`, compared without regard to case
* *WHEN* a query reads it
* *THEN* the pushdown SHALL load the table through `GET .../generic-tables/{table}` and plan it by the format that load reports, so a Delta table recreated as a Parquet table, or the reverse, SHALL be read in its new format
* *AND* after its generic table was dropped, after it was recreated in a format the adapter cannot read, or after it was recreated so that a note of `files` meets a `delta` or `parquet` load or a note of `delta` or `parquet` meets a file table, the query SHALL fail with an error that names the table, states the reason a refresh records in `SKIPPED_TABLES` for it or that its declared columns no longer match its format, and names `ALTER VIRTUAL SCHEMA ... REFRESH`
* *AND* when the load answers HTTP 403 or vends no usable credential, or the CONNECTION no longer sets `use_vended_credentials`, the query SHALL fail with the reason and MUST NOT name `REFRESH`, because a refresh would drop the table from the virtual schema
* *AND* the adapter MUST NOT plan the table as an Iceberg table

### Scenario: A scoped refresh loads only the requested generic tables

* *GIVEN* a `LAKEKEEPER` virtual schema and vending over a namespace that holds two Delta generic tables and an Iceberg table
* *WHEN* `ALTER VIRTUAL SCHEMA ... REFRESH TABLES` names one of the generic tables
* *THEN* the adapter SHALL list the namespace's Iceberg and generic identifiers without loading any table, and SHALL load and read the files of the requested generic table only
* *AND* the response SHALL carry only the requested table, per `vs-adapter/refresh-and-set-properties`
