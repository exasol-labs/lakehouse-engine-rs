# Feature: Create Virtual Schema

An Exasol user registers every Iceberg table in a configured namespace as a virtual table, resolved through an Iceberg REST catalog over S3-compatible storage, including AWS Glue with SigV4-signed requests. Each table's columns appear in Exasol with mapped SQL types, and each virtual table's own `adapterNotes` records its catalog identifier for later pushdowns.

## Background

* The `CATALOG_CONNECTION` property names the Exasol CONNECTION that holds the catalog endpoint and storage credentials, and `NAMESPACE` names the namespace to expose. The adapter resolves credentials through `ctx.connection`.
* The adapter holds no state between requests other than the schema-level, table-level, and column-level `adapterNotes` it returns, which Exasol persists and returns at pushdown time. `schemaMetadata.properties` is not used, because Exasol 2025.2.1 silently drops adapter-returned properties. `SYS.EXA_ALL_VIRTUAL_SCHEMAS.ADAPTER_NOTES` exposes the notes.
* Credentials never appear in a returned response or error message.
* The adapter is the Rust ADAPTER SCRIPT entry point of a single `.so` and speaks the Exasol virtual-schema JSON protocol.
* Schema mapping uses the mapping of `scan-types/type-mapping`. A column whose Arrow type Exasol cannot represent (list, struct, map, binary, out-of-range decimal) is declared `VARCHAR`, and does not make `createVirtualSchema` fail.
* The schema-level cluster-configuration entries follow `vs-properties/create-virtual-schema-adapter-notes`. The cluster node count is not recorded, because each pushdown reads it from its own UDF handshake (`pushdown/pushdown-planning`).
* A virtual table's identifier note is its table-level `adapterNotes`: a JSON object string whose `name` member holds the table's original-cased catalog identifier. Exasol persists it in `SYS.EXA_ALL_VIRTUAL_TABLES.ADAPTER_NOTES` and returns it on every pushdown in `involvedTables[i].adapterNotes` (verified on Exasol 2025.1.16 and 8.29.13, #425).
* With SigV4 enabled, table enumeration addresses the catalog under the `catalogs/{account-id}` REST prefix derived per `storage-access/pushdown-planning-cloud-credentials`, the same derivation the `loadTable` path uses. Glue rejects another prefix with `400 "Prefix must follow the 'catalogs/{catalogId}' format."`.
* On Glue (a SigV4 catalog per `connection/connection-credentials-sigv4`), enumeration lists only the configured namespace, because Glue namespaces are single-level and Glue rejects a `parent` listing with `400 "Glue dataCatalog does not support multipart namespace."`. Glue selects up to 100 tables per page before it drops views, so a page can carry no identifier and still a `next-page-token`.
* A namespace listing can include non-Iceberg tables, such as AWS Glue Hive external tables or Databricks Delta tables. Per-table schema resolution loads each table through `loadTable`, and a non-Iceberg table returns HTTP 404 (Iceberg REST `NoSuchTableException`, Glue `NoSuchIcebergTableException`). Databricks Unity Catalog answers HTTP 400 instead (`is not an Iceberg compatible table`). The adapter skips a 404 or 400 table, with a 400's load error as the skip reason. Every other per-table load failure aborts the request. A namespace in which every table is skipped is not an error: the virtual schema has no tables and one warning per skipped table.
* The adapter declares each column name uppercased with full Unicode case mapping (`str::to_uppercase`), the same fold the table name receives. Exasol resolves an unquoted identifier by uppercasing it, so verbatim Iceberg casing would force double quotes on every column name in user SQL. The shared `CatalogClient` listing pipeline is the one site that folds declared names for both catalog kinds.
* The fold expands `ß` to `SS`, so an Iceberg column `straße` is queryable only as `STRASSE`. Two columns that differ only in that expansion declare the same Exasol name, and the column path has no collision check.
* `vs-adapter/create-virtual-schema-declaration-details` owns multi-level namespace flattening, the non-ASCII round trip, the `database_version()` read, and `TIMESTAMP(p)` serialization.

## Scenarios

### Scenario: Adapter reports its pushdown capabilities

* *GIVEN* an Exasol session that has installed the VS adapter script
* *WHEN* Exasol sends a `getCapabilities` request to the adapter
* *THEN* the adapter SHALL return a JSON response of type `getCapabilities` whose list is every capability the adapter supports, less the names that the virtual schema's `EXCLUDED_CAPABILITIES` withholds per `vs-properties/excluded-capabilities`
* *AND* the capabilities list MUST NOT include `FN_PRED_GREATER` or `FN_PRED_GREATEREQUAL` (those names do not exist in the Exasol capability vocabulary, Exasol normalises `a > b` to `b < a` and `a >= b` to `b <= a` before it reaches the adapter), geospatial (`FN_ST_*`), Exasol-only session functions (`FN_CURRENT_USER`/`FN_SYS_GUID`/`FN_CURRENT_SCHEMA`), the session time zone functions (`FN_DBTIMEZONE`/`FN_SESSIONTIMEZONE`, see `pushdown/pushdown-planning-clock-functions`), `LITERAL_INTERVAL`, `FN_AGG_MEDIAN`, `FN_AGG_APPROXIMATE_COUNT_DISTINCT`, any `FN_AGG_GROUP_CONCAT*`/`FN_AGG_LISTAGG`, or an outer, all-condition, or Cartesian join capability
* *AND* every advertised capability name MUST be one the adapter can either push into the scan, fold into a literal, or decompose into a correct partial/merge plan, so the advertised set never claims behaviour the engine cannot execute correctly

### Scenario: Create virtual schema enumerates every table in the configured namespace

* *GIVEN* an Iceberg REST catalog reachable through the CONNECTION named by `CATALOG_CONNECTION`
* *AND* a `createVirtualSchema` request that supplies a `NAMESPACE` property naming an Iceberg namespace (one or more dot-separated levels, e.g. `finance` or `prod.finance`)
* *WHEN* Exasol sends the `createVirtualSchema` request
* *THEN* the adapter SHALL list every table contained in that namespace and, except on Glue, in each of its descendant namespaces, resolving credentials via `CATALOG_CONNECTION` and SigV4-signing the catalog requests when enabled
* *AND* on Glue, the adapter SHALL list the tables of the configured namespace only, SHALL send no namespace list request, and SHALL request each following page with the previous page's `next-page-token` until a page carries none, also after a page with no identifier, so a table past the first page is declared
* *AND* when SigV4 is enabled, the adapter SHALL address the table list requests under the `catalogs/{warehouse}` REST prefix derived per `storage-access/pushdown-planning-cloud-credentials`, so a bare-account-id `warehouse` produces the Glue-required `catalogs/{account-id}` prefix
* *AND* the adapter SHALL return a JSON response describing one virtual table per discovered Iceberg table, whose Exasol name is the namespace segments below the configured namespace plus the table name joined with `__` and uppercased, mapping each Iceberg field to an Exasol SQL type per the type-mapping table and declaring any incompatible type as VARCHAR rather than failing, and SHALL skip any listed table whose per-table `loadTable` returns HTTP 404 or 400 per the "One non-Iceberg table in the namespace is skipped" scenario
* *AND* the adapter SHALL declare each column's `"name"` as the Iceberg field name uppercased with FULL Unicode case mapping (Rust's `str::to_uppercase`), the same fold the table name receives, because Exasol resolves an unquoted identifier in user SQL by uppercasing it, so declaring the Iceberg casing verbatim would force every user query to double-quote every column name
* *AND* that fold SHALL be owned by exactly ONE site, the shared `CatalogClient` listing pipeline, which folds every declared name for BOTH catalog kinds and produces the `(name, Exasol type)` pairs the response's column list is built from, and no other code path SHALL declare a differently-cased name
* *AND* the full-Unicode fold's one-to-many expansions SHALL be recorded as a deliberate Exasol-target trade-off rather than left unstated: `ß` becomes `SS`, so an Iceberg column `straße` is queryable ONLY as the ASCII identifier `STRASSE` and the `ß`-bearing form resolves against no declared column, and two Iceberg columns in one table differing only in that expansion declare the same Exasol name with no collision check to reject it
* *AND* the adapter MUST NOT persist any catalog metadata between requests other than each virtual table's identifier note and the skipped-table list (`SKIPPED_TABLES`, per `vs-properties/create-virtual-schema-adapter-notes`) recorded in `adapterNotes`
* *AND* a `createVirtualSchema` request that resolves to a CATALOG kind and supplies no `NAMESPACE` property SHALL fail with the required-property error naming `NAMESPACE`, SUPERSEDING the unconditional form of this clause, because the `DIRECT_STORAGE` kind reaches its tables from the CONNECTION address alone and treats an absent `NAMESPACE` as the address itself, per `direct-storage/direct-storage-properties`

### Scenario: Enumeration fans out concurrently and loads only the current schema

* *GIVEN* an Iceberg REST namespace whose tables and descendant namespaces outnumber the enumeration's request cap
* *WHEN* the adapter enumerates it at `createVirtualSchema` or `REFRESH`
* *THEN* the adapter SHALL list the namespaces of one depth concurrently and load the listed tables concurrently, at most `METADATA_READ_CONCURRENCY` namespaces or tables at a time, and SHALL declare every table with its own columns
* *AND* every table and namespace listing SHALL request each following page with the previous page's `next-page-token` until a page carries none
* *AND* each enumeration `loadTable` SHALL request `snapshots=refs` and SHALL NOT send `X-Iceberg-Access-Delegation`, because enumeration reads only the current schema, while the Iceberg REST OpenAPI default for `snapshots` is `all` and a delegation header asks the catalog to mint storage credentials

### Scenario: Enumeration descends only into direct children of the listed namespace

* *GIVEN* an Iceberg REST catalog that answers `GET /namespaces?parent=<ns>` with namespaces that are not direct children of `<ns>`, such as `<ns>` itself or every top-level namespace
* *WHEN* the adapter enumerates the configured namespace
* *THEN* the adapter SHALL descend only into the listed namespaces that extend `<ns>` by exactly one level, because the Iceberg REST `listNamespaces` operation states that `GET /namespaces?parent=accounting` "must return a namespace, ["accounting", "tax"] only"
* *AND* the enumeration SHALL finish and declare each table once

### Scenario: One non-Iceberg table in the namespace is skipped rather than aborting the schema

* *GIVEN* a `createVirtualSchema` request whose configured namespace contains a mix of Iceberg tables and at least one non-Iceberg table (e.g. an AWS Glue Hive external table) that the catalog's table listing returns but whose per-table `loadTable` request returns HTTP 404, the Iceberg REST OpenAPI `NoSuchTableException` response ("table to load does not exist"), which AWS Glue returns as `NoSuchIcebergTableException: Input table is not an iceberg table`, or HTTP 400, which Databricks Unity Catalog returns as `is not an Iceberg compatible table`
* *WHEN* the adapter enumerates the namespace and resolves each table's schema
* *THEN* the adapter SHALL exclude the non-Iceberg table from the response `schemaMetadata.tables` list and complete `createVirtualSchema` successfully with the remaining Iceberg tables
* *AND* the adapter SHALL record no identifier note for the non-Iceberg table, so no unqueryable virtual table is advertised
* *AND* the adapter SHALL write one warning line to script output via `udf_log!(ctx, warn, ...)` naming the skipped Iceberg identifier and the reason, for a 400 the load error, and that message MUST NOT contain storage access keys, secret keys, session tokens, or any SigV4 signing key

### Scenario: A namespace whose every table is non-Iceberg yields an empty virtual schema

* *GIVEN* a `createVirtualSchema` request whose configured namespace lists only non-Iceberg tables, every listed table's per-table `loadTable` returns HTTP 404 or 400
* *WHEN* the adapter enumerates the namespace and resolves each table's schema
* *THEN* the adapter SHALL complete `createVirtualSchema` successfully with an empty `schemaMetadata.tables` list, rather than aborting
* *AND* the adapter SHALL write one `udf_log!(ctx, warn, ...)` warning line per skipped identifier, and none of those messages MUST contain storage access keys, secret keys, session tokens, or any SigV4 signing key

### Scenario: A table that cannot be read fails the request under every catalog kind

* *GIVEN* a virtual schema of any catalog kind over a source that lists a table of a supported kind whose load fails, for example because the catalog or the storage refuses the read with HTTP 403, a metadata or data file is missing or corrupt, two files store a column at types no widening rule folds, or the catalog or the storage stops answering
* *WHEN* the adapter loads that table for a `createVirtualSchema`, `refresh`, or `setProperties` request
* *THEN* the request SHALL fail at the first such table with an error that names the table by its Exasol name, carries the cause, and says to exclude the table with the `TABLE_EXCLUDE` property if only this table is affected
* *AND* the adapter MUST NOT skip the table or record it in `SKIPPED_TABLES`, which holds only a table the adapter does not support and a location without a data file
* *AND* the same request SHALL succeed once `TABLE_EXCLUDE` hides the table, per `vs-properties/table-filter`
* *AND* for a table of an Iceberg REST catalog the cause SHALL name the table by its dotted catalog identifier, per the scenario "A failed loadTable names the table it loads" of `catalog/pushdown-catalog-session`
* *AND* the error message MUST NOT contain storage access keys, secret keys, session tokens, or any SigV4 signing key

### Scenario: Create virtual schema fails clearly when the catalog is unreachable

* *GIVEN* the Iceberg REST catalog endpoint resolved from the CONNECTION cannot be reached
* *WHEN* Exasol sends a `createVirtualSchema` request
* *THEN* the adapter SHALL return an error describing that the catalog could not be reached or the namespace could not be listed, followed by every cause the HTTP client reports, such as a DNS, connection, or TLS failure
* *AND* when an `https://` endpoint answers without TLS, the error SHALL say that the server did not answer with TLS
* *AND* the error message MUST NOT contain storage access keys, secret keys, session tokens, or any SigV4 signing key

### Scenario: Create virtual schema records each table's catalog identifier in the table's adapterNotes

* *GIVEN* a `createVirtualSchema` request that lists one or more tables in the configured namespace
* *WHEN* the adapter builds the `createVirtualSchema` response
* *THEN* each returned virtual table SHALL carry an identifier note whose `name` is the table's catalog identifier: the dot-joined namespace segments and table name for Iceberg REST, Glue, and Unity Catalog, and the bare directory name for direct storage per `direct-storage/direct-storage-table-discovery`
* *AND* a pushdown SHALL recover that identifier from `involvedTables[i].adapterNotes` without listing the catalog, per `file-planning/pushdown-planning-file-resolution`

> Multi-level namespace flattening and its `__`-collision guard, the non-ASCII round trip, the
> single `ctx.database_version()` read that resolves the declared timestamp precision, and the
> `TIMESTAMP(p)` `fractionalSecondsPrecision` serialization live in
> `vs-adapter/create-virtual-schema-declaration-details`.
