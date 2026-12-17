# Feature: Delta Table Planning

The adapter resolves a Delta Lake table into the engine's `ScanSpec` at plan time, so file-level sharding, the pushdown wire format, streaming emit, and the memory model are shared with the Iceberg path.

## Background

* The adapter plans a Delta table at pushdown by replaying its Delta log from object storage.
* `file-planning/pushdown-statement-state` states how often a statement loads a Delta table and how each reference prunes it.
* The format that the catalog reports for a table decides how a pushdown plans it (`catalog/catalog-kind-rules`).
* Delta never writes a partition column's value into the data file, so the adapter passes each file's partition values to the scan (`scan-read-path/scan-execution-partition-values`).
* Pushdown under the Unity Catalog kind, and for a Lakekeeper Delta generic table, plans a Delta scan (`catalog/catalog-kind-rules`). Deletion vectors, partition values, and column mapping apply at scan time (`scan-read-path/scan-execution-delta-deletion-vectors`, `scan-read-path/scan-execution-partition-values`).
* File pruning on Delta log statistics runs at plan time (`delta/delta-file-pruning`), and the pushdown SQL carries no per-file statistics.
* Reader-feature gating is `delta/delta-reader-feature-gating`. Type mapping is `delta/delta-type-mapping`.
* A Delta table's logical schema, partition columns, and refused columns are decided once at `createVirtualSchema`. For a Unity Catalog table they come from Unity Catalog's copy: each column's `type_json` (the Delta `StructField` JSON), the `delta.columnMapping.mode` table property, and each column's `partition_index`, and `createVirtualSchema` reads no Delta log. For a Lakekeeper generic table they come from the same three values in the current version of its Delta log (`catalog/lakekeeper-generic-tables`). They are recorded in each column's note (`vs-adapter/column-source-notes`). A pushdown reads the gated Delta log for the feature gate, active files, deletion vectors, and partition values, checks the declaration against it (`delta/delta-table-planning-declaration-checks`), and takes no column type from it.
* Delta protocol "Column Mapping": the physical name is static and the display name can change. In `name` mode readers resolve columns, partition values, and statistics by physical name, and in `id` mode by `field_id`. A recorded binding key therefore names the same column after a source-side rename. Under `none` mode a declared name is the column's identity.
* The protocol honors `delta.columnMapping.mode` only when the table's protocol supports the `columnMapping` feature. The declaration takes the mode from the table property or log configuration alone, never from the protocol, so a pushdown compares the declaration with the mode the table's protocol honors and fails the query on disagreement.
* The scan treats `c IS NULL` as `false` for a non-nullable column. A stale non-nullable declaration would drop matching rows, so a pushdown fails a query whose declared non-nullable column the Delta log marks nullable. A declared nullable column that the log marks non-nullable plans normally.
* Scoped exception: a type change the declaration does not record, or one recorded after the last `REFRESH`, is not validated by the declaration. A data file written under an unsupported change fails the query at scan time, because the scan admits only the widening pairs `scan-types/type-relaxation` proves.
* Scoped exception: a column dropped at the source after the last `REFRESH`, under `name` or `id` mode, reads NULL from files written without it until `REFRESH`. A dropped non-nullable column fails a query that reads such a file (`scan-read-path/scan-execution-field-id-projection-absent-fields`). This mirrors the Iceberg exception in `file-planning/pushdown-planning-file-resolution`.
* The reader-feature gate stays at pushdown. A table the gate refuses is listed at `createVirtualSchema` and fails at query time.
* The scan decodes each percent-encoded `add.path` of the Delta log before it requests the object.
* Every failure returns an error, never a panic, and no error text carries a credential value.

## Scenarios

### Scenario: A Delta table returns the rows of its current version

* *GIVEN* Delta tables whose logs hold several commits: one that removes data files at a later
  version, one whose latest commit removes and re-adds a data file with a deletion vector, and one
  whose current state sits in a multi-part checkpoint
* *WHEN* a query reads each table through its virtual table
* *THEN* the query SHALL return exactly the rows of the table's current version, so the rows of a
  removed file are absent and each row of a re-added file is returned once, with the rows its
  deletion vector deletes left out

### Scenario: A catalog-managed Delta table reads at the version Unity Catalog ratified

* *GIVEN* a Delta table whose protocol declares the reader feature `catalogManaged` or
  `catalogOwned-preview`, whose Unity Catalog entry's `properties` name that feature as
  `delta.feature.catalogManaged` or `delta.feature.catalogOwned-preview`, for which Unity Catalog
  has ratified a version whose commit exists only as a staged commit file under
  `_delta_log/_staged_commits/`, and whose `_delta_log/` also holds a published commit past that
  version that the catalog never ratified
* *WHEN* a query over its virtual table runs
* *THEN* the adapter SHALL plan the table at the latest version Unity Catalog ratified, reading each
  commit that Unity Catalog lists as unpublished from the staged commit file the catalog names, so
  the rows the ratified version adds are returned
* *AND* the adapter MUST NOT read a commit past the ratified version, because the catalog, not
  `_delta_log/`, is the source of truth for a catalog-managed table's latest version
* *AND* the adapter SHALL take the ratified version and the unpublished commits from one Unity
  Catalog Delta Tables API request (`GET .../delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}`)
  per table load, and MUST NOT send it for a table whose entry's `properties` name neither feature
  and whose `_delta_log/` plans without it
* *AND* the adapter SHALL fail the query, naming the file name and the table root, when a commit's
  catalog-named file is not a staged commit file of that commit's own version, because a name with
  a path separator could address an object outside `_delta_log/_staged_commits/`

### Scenario: A Delta table read follows its log when its Unity Catalog entry names it catalog-managed wrongly

* *GIVEN* a Delta table whose protocol declares neither `catalogManaged` nor `catalogOwned-preview`,
  whose Unity Catalog entry's `properties` name `delta.feature.catalogManaged`, and for which Unity
  Catalog reports no ratified version
* *WHEN* a query over its virtual table runs
* *THEN* the adapter SHALL plan the table at the latest version its `_delta_log/` holds, as for a
  table that is not catalog-managed, because the log, not the entry, decides whether a table is
  catalog-managed

### Scenario: A catalog-managed Delta table Unity Catalog reports no ratified version for is refused

* *GIVEN* a Delta table whose protocol declares `catalogManaged`, whose Unity Catalog entry's
  `properties` name neither catalog-managed feature, and for which Unity Catalog reports no
  ratified version
* *WHEN* a query over its virtual table runs
* *THEN* the query SHALL fail with an error that names the table root and states that its log
  declares the table catalog-managed while Unity Catalog reports no ratified version for it
* *AND* the adapter SHALL have asked Unity Catalog for the table's commits before failing, so a
  catalog-managed table whose entry omits the feature key still reads at the version Unity
  Catalog ratified when the catalog reports one
* *AND* a table whose entry omits the feature key SHALL return the same rows as one whose entry
  names it when its published `_delta_log/` skips a version that exists only as a staged commit
  file, because the Delta protocol's reader requirements say "Readers must contact the catalog
  for information about unpublished ratified commits" and "If the catalog said `v` is the latest
  version, clients must ignore any later versions that may have been published"
* *AND* a table whose `_delta_log/` cannot be planned and for which Unity Catalog reports no
  ratified version, or does not answer, SHALL fail with the error of its `_delta_log/`

### Scenario: A partition column returns each row's logged value, including NULL

* *GIVEN* a Delta table partitioned by one column, whose active data files include one written to the
  Hive default partition directory because that row's partition value is NULL
* *WHEN* a query reads the partition column
* *THEN* each row SHALL carry the partition value its file's `add` action logs, because Delta stores
  that value only in the log and never inside the data file
* *AND* the row whose logged partition value is NULL SHALL read NULL, and MUST NOT read the
  directory text `__HIVE_DEFAULT_PARTITION__`

### Scenario: A deletion vector outside the protocol's storage kinds fails the query

* *GIVEN* a Delta log whose `add` action carries a deletion vector with a storage kind other than the
  Delta protocol's `u` (UUID-relative), `i` (inline), and `p` (absolute path)
* *WHEN* a query plans the table
* *THEN* the query SHALL fail with an error that names the data file and the storage kind, rather
  than reading the file with its deletion vector unapplied

### Scenario: Each logical field carries the binding key its column-mapping mode selects

* *GIVEN* three Delta tables registered in Unity Catalog, one per column-mapping mode: one whose
  `properties` set `delta.columnMapping.mode` to `name` and whose columns' `type_json` metadata each
  carry the `delta.columnMapping.physicalName` and `delta.columnMapping.id` the Delta log declares,
  one setting it to `id` with the same annotations, and one setting no mode at all
* *WHEN* `createVirtualSchema` declares each table's columns from that catalog metadata and the Delta
  format reader then resolves each table's scan
* *THEN* `createVirtualSchema` SHALL record each column's binding key in that column's OWN note, and
  the returned scan SHALL carry it on that column's OWN logical field, and neither SHALL carry a
  table-level column-mapping mode, a per-table column list, or any other Delta-named block, because
  the mode's only consumer is the choice of binding key and encoding the choice leaves nothing for a
  second home to drift from
* *AND* the Delta format reader SHALL take each logical field from the column notes and MUST NOT
  build one from the snapshot's schema at pushdown
* *AND* under `id` mode each logical field SHALL carry its `delta.columnMapping.id` as its field-id
  and SHALL carry NO physical name, because Delta writes Parquet field-ids in `id` mode and only there
* *AND* under `name` mode each logical field SHALL carry its `delta.columnMapping.physicalName` as its
  physical name and SHALL carry NO field-id, because the Delta protocol requires a `name`-mode reader
  to match on the physical name and a carried field-id would offer a second, unauthorized key
* *AND* under `none` mode each logical field SHALL carry NEITHER a field-id NOR a physical name, so
  the scan binds it by its own logical name, because an ordinal is a value the writer never wrote into any file, and carrying it invites a
  false match against a file that happens to carry field-ids
* *AND* a column under `id` or `name` mode whose `type_json` lacks the annotation its mode requires,
  or carries it malformed, SHALL be declared with a note whose refusal names the column, the mode,
  and the problem, and `createVirtualSchema` SHALL neither fail nor skip the table, because its
  ordinal position and its logical name are values the writer never used and the refusal is scoped
  to the column as `delta/delta-type-mapping` scopes a type refusal
* *AND* the reader SHALL still carry an EMPTY `schema.name-mapping.default` list, because a
  name-mapping entry is a table-level fallback for files lacking field-ids and the per-column physical
  name is the authoritative declaration that replaces it for Delta

### Scenario: Delta planning resolves its storage credential through the table's own catalog

* *GIVEN* a Delta table registered in a Unity Catalog, and a CONNECTION that either enables
  `use_vended_credentials` or supplies static storage credentials
* *WHEN* a query reads the table
* *THEN* under vending the adapter SHALL read the table's log and data files with the credential Unity
  Catalog vends for that table, terminated through the shared vended-storage policy
  (`unity-catalog/unity-catalog-vended-credentials`), and with vending disabled it SHALL read them
  with the CONNECTION's static storage credential, and both SHALL return the same rows
* *AND* under vending the query SHALL fail with an error naming the table when its catalog reported
  no vending key, and MUST NOT fall back to the CONNECTION's static credential, because that would
  read object storage with a credential the operator did not select for this table
* *AND* no error on this path SHALL contain a vended or static credential value

### Scenario: An empty table storage location is rejected before any object-store access

* *GIVEN* a Delta table whose catalog metadata carries an absent or empty storage location
* *WHEN* a query plans the table
* *THEN* the query SHALL fail with an error naming the table and its empty storage location, with the
  same text whether or not the CONNECTION enables `use_vended_credentials`
* *AND* the error MUST NOT name the catalog URI, the CONNECTION's endpoint, or any other
  CONNECTION-derived value in place of the location, because none of them denotes the table's object
  store, matching the rule `file-planning/pushdown-planning-file-resolution` applies to an empty
  Iceberg table `location`
* *AND* the adapter MUST NOT request vended credentials or read object storage for that table
