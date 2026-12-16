# Feature: Delta Table Planning

The adapter resolves a Delta Lake table into the engine's `ScanSpec` at plan time, so file-level sharding, the pushdown wire format, streaming emit, and the memory model are shared with the Iceberg path.

<!-- DELTA:CHANGED -->
## Background

* The adapter plans a Delta table at pushdown by replaying its Delta log from object storage.
* `file-planning/pushdown-statement-state` states how often a statement loads a Delta table and how each reference prunes it.
* The format that the catalog reports for a table decides how a pushdown plans it (`vs-adapter/catalog-kind-selection`).
* Delta never writes a partition column's value into the data file, so the adapter passes each file's partition values to the scan (`scan-read-path/scan-execution-partition-values`).
* Pushdown under the Unity Catalog kind, and for a Lakekeeper Delta generic table, plans a Delta scan (`vs-adapter/catalog-kind-selection`). Deletion vectors, partition values, and column mapping apply at scan time (`scan-read-path/scan-execution-delta-deletion-vectors`, `scan-read-path/scan-execution-partition-values`).
* File pruning on Delta log statistics runs at plan time (`delta/delta-file-pruning`), and the pushdown SQL carries no per-file statistics.
* Reader-feature gating is `delta/delta-reader-feature-gating`. Type mapping is `delta/delta-type-mapping`.
* A Delta table's logical schema, partition columns, and refused columns are decided once at `createVirtualSchema`. For a Unity Catalog table they come from Unity Catalog's copy: each column's `type_json` (the Delta `StructField` JSON), the `delta.columnMapping.mode` table property, and each column's `partition_index`, and `createVirtualSchema` reads no Delta log. For a Lakekeeper generic table they come from the same three values in the current version of its Delta log (`vs-adapter/lakekeeper-generic-tables`). They are recorded in each column's note (`vs-adapter/column-source-notes`). A pushdown reads the gated Delta log for the feature gate, active files, deletion vectors, and partition values, checks the declaration against it (`delta/delta-table-planning-declaration-checks`), and takes no column type from it.
* Delta protocol "Column Mapping": the physical name is static and the display name can change. In `name` mode readers resolve columns, partition values, and statistics by physical name, and in `id` mode by `field_id`. A recorded binding key therefore names the same column after a source-side rename. Under `none` mode a declared name is the column's identity.
* The protocol honors `delta.columnMapping.mode` only when the table's protocol supports the `columnMapping` feature. The declaration takes the mode from the table property or log configuration alone, never from the protocol, so a pushdown compares the declaration with the mode the table's protocol honors and fails the query on disagreement.
* The scan treats `c IS NULL` as `false` for a non-nullable column. A stale non-nullable declaration would drop matching rows, so a pushdown fails a query whose declared non-nullable column the Delta log marks nullable. A declared nullable column that the log marks non-nullable plans normally.
* Scoped exception: a type change the declaration does not record, or one recorded after the last `REFRESH`, is not validated by the declaration. A data file written under an unsupported change fails the query at scan time, because the scan admits only the widening pairs `scan-types/type-relaxation` proves.
* Scoped exception: a column dropped at the source after the last `REFRESH`, under `name` or `id` mode, reads NULL from files written without it until `REFRESH`. A dropped non-nullable column fails a query that reads such a file (`scan-read-path/scan-execution-field-id-projection-absent-fields`). This mirrors the Iceberg exception in `file-planning/pushdown-planning-file-resolution`.
* The reader-feature gate stays at pushdown. A table the gate refuses is listed at `createVirtualSchema` and fails at query time.
* The scan decodes each percent-encoded `add.path` of the Delta log before it requests the object.
* Every failure returns an error, never a panic, and no error text carries a credential value.
<!-- /DELTA:CHANGED -->

## Scenarios

### Scenario: A Delta table returns the rows of its current version

* *GIVEN* Delta tables whose logs hold several commits: one that removes data files at a later
  version, one whose latest commit removes and re-adds a data file with a deletion vector, and one
  whose current state sits in a multi-part checkpoint
* *WHEN* a query reads each table through its virtual table
* *THEN* the query SHALL return exactly the rows of the table's current version, so the rows of a
  removed file are absent and each row of a re-added file is returned once, with the rows its
  deletion vector deletes left out
