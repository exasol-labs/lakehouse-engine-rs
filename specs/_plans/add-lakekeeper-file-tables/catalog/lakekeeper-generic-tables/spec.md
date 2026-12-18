<!-- DELTA:CHANGED -->
# Feature: Lakekeeper Generic Tables

A virtual schema over a Lakekeeper catalog exposes the catalog's Delta and Parquet generic tables, and each generic table of another format as a file table, beside its Iceberg tables when its `CATALOG_KIND` is `LAKEKEEPER`. Lakekeeper catalogs a generic table's name, format, and base location, and the adapter reads its columns and rows from the files under that location with the credentials Lakekeeper vends for the table.
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
## Background

* Lakekeeper serves generic tables under `/lakekeeper/v1/{prefix}/namespaces/{namespace}/generic-tables` (list, paginated by `pageToken` and `next-page-token`) and `.../generic-tables/{table}` (load), where `{prefix}` is the Iceberg REST catalog prefix. A load answers `table.format`, `table.base-location`, `table.doc`, and, when the request sends `X-Iceberg-Access-Delegation: vended-credentials`, `storage-credentials`. The `schema` field is informational, and Lakekeeper validates it against no data file.
* Lakekeeper serves that API beside the catalog, not under it: the adapter takes its base from the CONNECTION's catalog URI with the trailing `/catalog` replaced by `/lakekeeper`, under the origin rule of the permission check's management URL (`access-control/lakekeeper-permission-check`), and `{prefix}` from the session's `/v1/config` prefix.
* Generic tables and Iceberg tables share one identifier space in a namespace, so a name never denotes both.
* The `LAKEKEEPER` catalog kind (`catalog/catalog-kind-selection`) is the Iceberg REST kind plus generic tables: its Iceberg tables, CONNECTION, catalog session, and `CATALOG_PREFIX` follow every Iceberg REST rule. The Iceberg REST kind lists no generic table.
* A generic table's `format` is compared without regard to case: `delta` is planned as a Delta table (`delta/delta-table-planning`), `parquet` as a directory of Parquet files under `base-location` (`direct-storage/parquet-directory-seam`), and any other format except `iceberg` as a file table (`catalog/lakekeeper-file-tables`).
* The adapter reads a generic table's files only with the credential Lakekeeper vends for it, terminated through the shared vended-storage policy (`storage-access/pushdown-planning-cloud-credentials-vended-storage`), never with the CONNECTION's static or assumed-role storage keys.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: A generic table the adapter cannot read is skipped with its reason

* *GIVEN* a `LAKEKEEPER` virtual schema over a Lakekeeper namespace that holds an Iceberg table, a Delta generic table, a generic table that reports no format, a generic table of format `iceberg`, and a Parquet generic table whose `base-location` holds no data file
* *WHEN* `createVirtualSchema` completes, once through a CONNECTION that sets `use_vended_credentials` and once through one that does not
* *THEN* with vending, the table without a format SHALL be absent from the response and recorded in `SKIPPED_TABLES` with the reason `generic table reports no format`, and the `iceberg` table with the reason `generic table format 'iceberg' is not readable as a generic table; register it as an Iceberg table`, and the adapter MUST NOT load either
* *AND* with vending, the empty Parquet generic table SHALL be absent from the response and recorded with the reason `holds no data file`, as an empty direct-storage directory is
* *AND* without vending, every generic table SHALL be absent from the response and recorded in `SKIPPED_TABLES` with the reason `generic tables need use_vended_credentials in the CONNECTION`, the Iceberg table SHALL be listed, and the adapter MUST NOT load any generic table or read its files
* *AND* the adapter SHALL write one warning line per skipped generic table, per `vs-properties/create-virtual-schema-adapter-notes`
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request

* *GIVEN* a `LAKEKEEPER` virtual schema and vending, over a namespace whose listing names a Delta, a Parquet, or a file generic table
* *WHEN* `createVirtualSchema`, `refresh`, or `setProperties` loads that table and reads its files
* *THEN* the table SHALL be skipped and recorded in `SKIPPED_TABLES` with its reason when the generic-table load answers HTTP 404 (reason `catalog reported it is not a loadable generic table`) or HTTP 403 (the redacted refusal), when the load vends no credential whose `prefix` covers `base-location`, or when `base-location` is absent, empty, or of a URI scheme the vended-storage policy selects no backend for, because each is a fault of that table alone and one such table MUST NOT block the virtual schema
* *AND* a Delta table whose current snapshot `delta_kernel` refuses to load, such as one whose protocol lists an unrecognized or kernel-rejected reader feature, a reader version outside 1 to 3, or `catalogManaged` or `catalogOwned-preview`, which need a catalog commit lookup Lakekeeper does not offer, SHALL be skipped with the reason `Delta log cannot be read: <kernel error>`
* *AND* the request SHALL fail with an error naming the table and its `base-location` when the load answers any other non-2xx status or no answer, when a Delta table's log cannot be read from storage, or when a Parquet footer cannot be read, because these failures signal a catalog or storage fault that skipping would hide behind a partial schema
* *AND* a Delta table whose snapshot loads and whose reader features the allow-list gate of `delta/delta-reader-feature-gating` refuses SHALL be listed, and its queries SHALL fail at pushdown, as for a Unity Catalog Delta table
* *AND* no error or skip reason SHALL contain a vended or static credential value
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: A generic table is read only with the credential Lakekeeper vends for it

* *GIVEN* a `LAKEKEEPER` virtual schema and vending over a Delta, a Parquet, and a file generic table, and a CONNECTION that also supplies static storage keys
* *WHEN* a query reads each table
* *THEN* the adapter SHALL read the table's log, footers, and listing, and the scan its data files, and sign a file table's `FILE_URL`s, with the vended credential whose `prefix` covers the table's `base-location`, sealed into the scan spec per `storage-access/scan-spec-credential-reference`
* *AND* when the load answers no storage credential covering `base-location`, such as under a storage profile that offers only remote signing, the query SHALL fail with an error naming the table and its location, and MUST NOT fall back to the CONNECTION's static keys
* *AND* a `base-location` with an absent or empty value, or a URI scheme the vended-storage policy does not select a backend for, SHALL fail the query with an error naming the table and the location
* *AND* when the CONNECTION no longer sets `use_vended_credentials`, a query on a generic table SHALL fail before any catalog request with an error naming the table and stating that generic tables need `use_vended_credentials` in the CONNECTION
* *AND* no error on this path SHALL contain a vended or static credential value
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: A generic note the virtual schema cannot plan is refused with a refresh hint

* *GIVEN* a virtual table of a `LAKEKEEPER` virtual schema whose identifier note carries a `format` member other than `iceberg`, compared without regard to case
* *WHEN* a query reads it
* *THEN* the pushdown SHALL load the table through `GET .../generic-tables/{table}` and plan it by the format that load reports, so a Delta table recreated as a Parquet table, or the reverse, SHALL be read in its new format
* *AND* after its generic table was dropped, after it was recreated in a format the adapter cannot read, or after it was recreated so that a note of `files` meets a `delta` or `parquet` load or a note of `delta` or `parquet` meets a file table, the query SHALL fail with an error that names the table, states the reason a refresh records in `SKIPPED_TABLES` for it or that its declared columns no longer match its format, and names `ALTER VIRTUAL SCHEMA ... REFRESH`
* *AND* when the load answers HTTP 403 or vends no usable credential, or the CONNECTION no longer sets `use_vended_credentials`, the query SHALL fail with the reason and MUST NOT name `REFRESH`, because a refresh would drop the table from the virtual schema
* *AND* the adapter MUST NOT plan the table as an Iceberg table
<!-- /DELTA:CHANGED -->
