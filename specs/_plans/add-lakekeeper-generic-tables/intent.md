# Intent: add-lakekeeper-generic-tables

## Interview

- Q: Lakekeeper generic tables carry an opaque `format` string. Which formats should a Lakekeeper virtual schema expose as virtual tables, with every other format skipped?
  A: Delta + Parquet. `delta` reads through the existing delta-kernel reader, `parquet` reads `base-location` as a Parquet directory with Hive partitioning through the direct-storage seam. Lance, CSV, JSON, and others are skipped with a reason.
  Rejected: Delta only; Parquet only.
- Q: A generic table's `schema` field is free-form and unvalidated. Where should CREATE and REFRESH take a generic table's columns from?
  A: Read the data. Delta: the Delta log's schema. Parquet: the footers, through the shared directory seam. Needs storage credentials at CREATE.
  Rejected: trust the `schema` field.
- Q: When should the Iceberg REST catalog kind list generic tables?
  A: Opt-in property: a new virtual schema property turns listing on, default off.
  Rejected: always, when the catalog serves the generic-table API.
- Q: PR feedback: is an opt-in property the right switch?
  A: "it would be cleaner if we define a new catalog type LAKEKEEPER instead of adding a VS property that only makes sense for lakekeeper." `CATALOG_KIND = 'LAKEKEEPER'` replaces the `GENERIC_TABLES` property.
- Q: Should the Lakekeeper permission check (`permission_check = LAKEKEEPER`) cover generic tables in this plan?
  A: Yes, in this plan: send a `generic-table` `read_data` check per generic table in the same batch-check.
  Rejected: refuse generic tables under the check and extend it in a follow-up.
- Q: The plan holds about 13 to 15 scenarios. Should it be split, Delta first and Parquet as a follow-up?
  A: One plan.
  Rejected: split, Delta first.
- Q: Where do the storage credentials for a generic table's files come from?
  A: Vended only. Generic tables need vended credentials; a schema whose CONNECTION does not set `use_vended_credentials` skips them.
  Rejected: the same rule as Iceberg tables (vended, or the CONNECTION's static or assumed-role keys).

## Directions

- [D1] The identifier note of a generic table carries `"generic": "delta"` or `"parquet"`; a pushdown loads the generic-table endpoint by the note and refuses a load whose format differs, because Iceberg and generic tables share one identifier space and probing both costs a failed request per query.
- [D2] The engine-side Lakekeeper client wraps the Iceberg REST client and reads Delta logs and Parquet footers itself, because `lakehouse-catalog` declares no Delta, Arrow, or Parquet dependency.
- [D3] A generic Delta table's log schema is declared through the existing Delta `type_json` declaration path, so column mapping, partitions, and refusals follow `delta/delta-table-planning` unchanged.
- [D4] A Parquet generic table honors `MERGE_SCHEMA` and `HIVE_PARTITIONING` as direct storage does, because it reads through the same directory seam.
- [D5] A catalog that answers the generic-table listing with a non-2xx status fails the request, because the user opted in and a silent empty listing would hide a misconfigured catalog.
- [D6] A generic table's `doc` is its table comment, and its columns carry no comment, because the Lakekeeper `schema` field is unvalidated and Parquet has no description.
- [D7] At CREATE, a generic table whose load answers 404 or whose Delta snapshot the kernel refuses is skipped, and every other load, credential, location, storage, or footer failure fails the request, mirroring the Iceberg REST rule that skips a 404 and aborts on other load failures.
- [D8] The allow-list reader-feature gate and the Delta declaration checks stay at pushdown, as for Unity Delta tables; only a snapshot the kernel itself refuses is decided at CREATE, because CREATE needs that snapshot for the columns.
- [D9] The generic-table API base is the catalog URI with `/catalog` replaced by `/lakekeeper`, as the management URL is derived, because Lakekeeper serves it beside the catalog and no CONNECTION field names it.
- [D10] An unparseable `MERGE_SCHEMA` or `HIVE_PARTITIONING` is rejected under the `LAKEKEEPER` kind, because that kind reads them.
- [D12] The `LAKEKEEPER` kind is the Iceberg REST kind plus generic tables: same CONNECTION validation, session, `CATALOG_PREFIX`, and Iceberg table rules, so its Iceberg tables behave as under Iceberg REST.
- [D13] `permission_check = LAKEKEEPER` stays accepted under the Iceberg REST kind and is also accepted under the `LAKEKEEPER` kind, because moving it would break existing virtual schemas; only the wrong-kind error wording changes.
- [D14] The `LAKEKEEPER` kind checks the `/catalog` URI suffix on every request before any catalog request, because its generic-table API address is derived from it.
- [D11] The CONNECTION's identity needs `select` (`read_data`) on each exposed generic table, or its namespace or warehouse, because Lakekeeper vends a generic table's credentials only to a caller with data permissions; the docs state it.
- [D15] A generic table the CONNECTION's identity can describe but not read (Lakekeeper answers its load with no credentials) fails CREATE, REFRESH, and SET PROPERTIES like any other missing credential, because a partial schema would hide the missing grant; TABLE_EXCLUDE hides such a table.
- [D16] A multi-level namespace is encoded in the generic-table path as the Iceberg REST client encodes it, joined by the 0x1F unit separator, an unverified assumption that the child-namespace case of the listing test proves.
