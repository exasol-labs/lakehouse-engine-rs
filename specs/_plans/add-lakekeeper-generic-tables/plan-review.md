# Plan Review Findings: add-lakekeeper-generic-tables

## Summary
- Axes checked: 4/4
- Total findings: 12 (Blockers: 6, Findings: 6)
- Intent Fidelity blockers: 0

## Intent Fidelity
No objection. Axis checked: each of the 7 `## Interview` answers maps to plan content. Delta and Parquet only, with other formats skipped, is in the `lakekeeper-generic-tables` skip scenario. Columns come from the files, never from `schema`, in the listing scenario ("MUST NOT read a generic table's `schema`"). Opt-in `GENERIC_TABLES = 'TRUE'`, default off, Iceberg REST only, is in the property deltas and scenario 1. The permission check uses `generic-table` `read_data` in the permission-check delta. The work is one plan. Credentials are vended only, and generic tables are skipped without `use_vended_credentials`. The plan adds no work beyond the request and drops no part of it.

## Feasibility

#### [HIDDEN_DEPENDENCY] BLOCKER
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § Background (first bullet), `plan.md` § Requirements "Catalog crate"
- Issue: The Generic Table API sits at the server root, not under the catalog URI. The v0.13.1 OpenAPI `servers` entry is `{scheme}://{host}{basePath}` with paths `/lakekeeper/v1/{prefix}/...`, and the Lakekeeper docs show `/lakekeeper/v1/...` next to `/management/v1/...`, not under `/catalog`. The CONNECTION address is the catalog URI, for example `http://lk:8181/catalog`. The plan never says how the adapter derives the `/lakekeeper/v1` base from that URI. `lakekeeper_management_url` does this for the management API, and it requires a URI that ends in `/catalog`. The plan also never says what happens when `/v1/config` returns no prefix. The test `generic_tables_on_a_catalog_without_the_api_fails` depends on both rules: the local `iceberg-rest-fixture` is addressed as `http://host:8181`, with no `/catalog` suffix and no prefix. On that catalog the request fails on the URI form before any 404/405 can arrive, which the scenario does not expect.
- Fix: Add a Background bullet to `vs-adapter/lakekeeper-generic-tables/spec.md` that states the URL rule: the base is the catalog URI with its trailing `/catalog` replaced by `/lakekeeper`, under the same origin rule as `lakekeeper_management_url`. State the error for a URI that does not end in `/catalog` and for an absent prefix. Then change the scenario "A catalog without the generic-table API fails the request" to list those errors next to the non-2xx statuses. Align `generic_tables_on_a_catalog_without_the_api_fails` in `plan.md` § Verification with the error the fixture actually produces.

#### [NFR_IGNORED] FINDINGS
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § "Delta and Parquet generic tables are listed…"
- Issue: CREATE, a full REFRESH, and every SET PROPERTIES now replay each exposed Delta log and read Parquet footers under each `base-location`. `MERGE_SCHEMA` defaults to TRUE, so they read every footer. Only the loads are bounded ("at most `METADATA_READ_CONCURRENCY` loads at a time"). No bound covers the log replays and footer reads, and nothing states the cost for a namespace with many or large generic tables.
- Fix: In that scenario, state that the log and footer reads of the generic tables share the `METADATA_READ_CONCURRENCY` bound, or name the bound they use. Add one line to the `docs/catalogs.md` item in `plan.md` § Impact on the CREATE cost under `MERGE_SCHEMA = TRUE`.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: `intent.md` § Directions [D7], `plan.md` § Dependencies
- Issue: Lakekeeper vends credentials on a generic-table load only when the caller holds data permissions. In `load.rs` at v0.13.1, `storage_credentials` stays `None` when `storage_permissions` is `None`. CREATE loads through the CONNECTION identity, so that identity needs `read_data` (`select`) on every generic table it exposes. Otherwise D7 fails the request. The plan never states this grant requirement, and the docs item in Impact does not name it.
- Fix: Add a direction that the CONNECTION identity needs `select` on the generic tables, or on their namespace or warehouse, to receive vended credentials. Add that requirement to the `docs/catalogs.md` item in `plan.md` § Impact.

## Requirement Quality

#### [REQUIREMENT_CONFLICT] BLOCKER
- Location: `plan.md` § Impact ("`MERGE_SCHEMA` and `HIVE_PARTITIONING` now affect Parquet generic tables under the Iceberg REST kind"), `intent.md` [D4], `vs-properties/property-name-validation/spec.md`
- Issue: The recorded `direct-storage/direct-storage-properties` spec says: "The properties are read only under `CatalogKind::DirectStorage`. The Iceberg REST and Unity Catalog kinds ignore them and do not reject them." Its scenario adds: "all three of this feature's properties SHALL be IGNORED rather than rejected under the Iceberg REST … kinds, even when a value is unparseable". The plan makes the Iceberg REST kind read both properties but carries no delta for that feature. So an unparseable `MERGE_SCHEMA` under Iceberg REST with `GENERIC_TABLES = 'TRUE'` is both ignored (recorded spec) and in effect (this plan).
- Fix: Add a CHANGED delta for `direct-storage/direct-storage-properties`. Its Background must say that the Iceberg REST kind reads `MERGE_SCHEMA` and `HIVE_PARTITIONING` when `GENERIC_TABLES` is `TRUE`. Its scenario "An unparseable MERGE_SCHEMA or HIVE_PARTITIONING value is rejected, never defaulted" must say whether an unparseable value is rejected under Iceberg REST with `GENERIC_TABLES = 'TRUE'` and ignored otherwise. Add the matching row to `plan.md` § Features and § Verification.

#### [REQUIREMENT_CONFLICT] BLOCKER
- Location: `delta/delta-table-planning/spec.md` § Background ("Pushdown under the Unity Catalog kind, and for a Lakekeeper Delta generic table, plans a Delta scan (`vs-adapter/catalog-kind-selection`)"), `vs-adapter/lakekeeper-generic-tables/spec.md` (Delta and Parquet pushdown scenarios)
- Issue: The recorded scenario `vs-adapter/catalog-kind-selection/Absent CATALOG_KIND resolves the Iceberg REST catalog kind` says: "an Iceberg REST pushdown SHALL plan files from the Iceberg table metadata that the table's `loadTable` GET returns". Under this plan, an Iceberg REST pushdown of a generic table plans from a Delta log or a Parquet directory and "MUST NOT send an Iceberg `loadTable`". The delta-table-planning delta also cites `catalog-kind-selection` as the authority for the Lakekeeper Delta case, but that feature says nothing about it. `catalog-kind-selection` has no delta in this plan.
- Fix: Add a CHANGED delta for `vs-adapter/catalog-kind-selection`. Scope the `loadTable` step of "Absent CATALOG_KIND resolves the Iceberg REST catalog kind" to tables whose identifier note does not carry `"generic": true`. Extend "A Unity Catalog or Glue table is planned by the format its catalog reports" to cover a Lakekeeper generic table: `delta` plans a Delta scan and `parquet` plans a directory scan. Alternatively, point the delta-table-planning Background at `vs-adapter/lakekeeper-generic-tables` instead.

#### [COMPLETENESS_GAP] BLOCKER
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § "A generic table the adapter cannot read is skipped with its reason", `intent.md` [D7]
- Issue: At CREATE, each exposed generic table is loaded and its files are read. The spec does not say whether the whole request fails or only the table is skipped when one of these steps fails. The failure cases are:
  - The generic-table load answers 403 or 404 (for example, a table dropped between list and load).
  - `base-location` holds no `_delta_log`.
  - The kernel rejects the snapshot (`geospatial`, an unknown feature).
  - No vended credential covers `base-location`.
  - `base-location` has an unsupported scheme.
  - A footer cannot be read.

  [D7] says such a table "fails the request", but the matching step in the spec sits only in the pushdown scenario ("WHEN a query reads each table"). The recorded Iceberg REST rule skips a table whose load answers 400 and records the load error (`vs-adapter/create-virtual-schema` "One non-Iceberg table in the namespace is skipped rather than aborting the schema"). Fail and skip are both plausible, and nothing decides between them. So one broken generic table may or may not take down every Iceberg table of the schema.
- Fix: Add a scenario to `vs-adapter/lakekeeper-generic-tables/spec.md` that lists each CREATE-time failure above and states its outcome: fail the request with an error naming the table and its location, or skip the table with a named reason. Match [D7] to that decision. Add the skip reasons to the `create-virtual-schema-adapter-notes` delta, and add the test row to `plan.md` § Verification.

#### [AMBIGUOUS_REQUIREMENT] BLOCKER
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § "A generic note the virtual schema cannot plan is refused with a refresh hint"
- Issue: The scenario requires a refusal "after it was recreated with another format", with the cause "its format now differs from the declared columns". The identifier note holds only `name` and `generic`, so it records no format. A Delta table under `none` column mapping with flat types may declare column notes that a Parquet directory plan accepts. In that case the pushdown has no way to tell that the format changed, and it plans the table without a refusal. No test can then show the required error.
- Fix: Choose one option.
  - Record the declared format in the identifier note, for example `"generic": "delta"` or `"format"`. Update `table-identity` in `architecture.md` and the note scenario to match.
  - State the test that detects the change, for example that the column notes carry a Delta-only source type. Name it in the scenario.
  - Drop the "recreated with another format" case.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § "A generic table the adapter cannot read is skipped with its reason" ("the adapter MUST NOT load it")
- Issue: The spec skips a `lance` table without loading it, so it relies on the listing's `format`. In the OpenAPI, `GenericTableIdentifier.format` is nullable (`type: [string, 'null']`). The spec states no outcome when the listing omits the format.
- Fix: Add a step: when the listing reports no `format`, the adapter loads the table and decides from `table.format` in the load answer.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § "A Delta generic table returns the rows of its current version…" ("with no catalog-managed commit lookup")
- Issue: The `delta/delta-reader-feature-gating` allow-list admits `catalogManaged` and `catalogOwned-preview`, and those tables need a catalog-ratified version. A Lakekeeper generic Delta table has no commit lookup, and the spec states no outcome for a table whose protocol declares either feature.
- Fix: Add a step: a generic Delta table that declares `catalogManaged` or `catalogOwned-preview` fails with an error naming the table and the feature. State whether it fails at CREATE or at pushdown, consistent with the CREATE-failure decision above.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § "Without GENERIC_TABLES the Iceberg REST kind sends no generic-table request" (last AND step)
- Issue: The step that rejects `GENERIC_TABLES = 'TRUE'` under `UNITY_CATALOG`, `GLUE`, or `DIRECT_STORAGE` sits in a scenario whose GIVEN has the property absent or `FALSE`, so it cannot hold under that GIVEN. It also does not say whether this error joins the single combined error of `vs-properties/property-value-validation`, which lists every invalid value with every unknown name, or is reported on its own.
- Fix: Move the step into its own scenario, for example "GENERIC_TABLES = 'TRUE' under another catalog kind fails the request". State whether its error is an entry of the combined validation error or is raised after it.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `vs-adapter/lakekeeper-generic-tables/spec.md` § "A generic table the adapter cannot read…" (without-vending step), § "A catalog without the generic-table API fails the request"
- Issue: Without vending, every generic table is recorded in `SKIPPED_TABLES`, which requires the generic listing. So the listing is still sent, and a catalog without the API still fails the request. Neither scenario states this. A reader could also take "MUST NOT load any generic table" to mean that no generic-table request is sent at all.
- Fix: Add an AND step to the without-vending case: the adapter still lists generic tables, and a non-2xx listing still fails the request.

No objection on `[BACKGROUND_DRIFT]`. Axis checked: each Background line the deltas add is used by a step. The shared identifier space is used by the note rule, case-insensitive `format` by the `Delta` child-namespace table, and the `doc` source by the comment scenario.

## Design Depth

#### [ARCHITECTURE_DRIFT] BLOCKER
- Location: `architecture.md` (delta), `plan.md` § Summary and § Requirements, `intent.md` [D1]
- Issue: `plan.md` and [D1] state architecture facts that the delta lacks.
  - **Data flow.** CREATE, REFRESH, and SET PROPERTIES of a generic table read object storage (Delta log, Parquet footers) with a vended credential. § Data Flow still reads "CREATE or REFRESH VIRTUAL SCHEMA -> vs-adapter -> lakehouse-catalog -> catalog service", and the delta has no Data Flow block.
  - **Interface.** A pushdown loads by the note's `generic` member, but the engine-side scan load `ScanCatalog::load_for_scan(table_identifier: &str, …)` and `ScanCatalog::authorize(identifiers: &[&str], …)` take identifier strings only. The plain `IcebergRestCatalogClient` must also refuse a generic note when `GENERIC_TABLES` is off. This interface change is not stated anywhere.
  - **Constraint and ADR.** § Constraints says "a scan load matches only the loaded table's format tag", which repeats ADR `pushdown-loads-tables-through-the-catalog-client` ("only the loaded table's format tag is matched after the kind"). The Lakekeeper client dispatches on a note member before it loads. The delta neither updates that constraint nor explains how the dispatch conforms.
  - **Dependency.** vs-adapter now reads Delta logs and footers itself, but its `depends on` list still omits format-readers.
- Fix:
  - Add a `## Data Flow` CHANGED block whose CREATE line includes the generic-table path: vs-adapter -> lakehouse-catalog -> Lakekeeper Generic Table API, then -> format-readers -> object storage with the vended credential.
  - Add a `## Constraints` CHANGED block. It must state that the engine-side scan load and the permission check receive each identifier together with its note's `generic` flag. It must state that the flag chooses only which load endpoint the client calls inside its one scan load, while the loaded table's format tag alone chooses the reader. This keeps the plan within the ADR.
  - Add format-readers to vs-adapter's `depends on`.
  - Name the `ScanCatalog` signature change in `plan.md` § Requirements.

No objection on `[ADR_OVERPROMOTION]`. Axis checked: `intent.md` has no `ADR: yes` direction.

No objection on `[ADR_CONFLICT]` beyond the item above. Axis checked against the ADR digest:
- `iceberg-rest-requests-run-on-the-catalog-session`: the generic list and load are free functions over `CatalogSession`, which conforms.
- `adapter-notes-live-at-the-level-they-describe`: `generic` is in the table note, which conforms.
- `permission-check-runs-where-a-pushdown-first-reads-table-metadata`: generic checks share the one batch-check, which conforms.
- The vended-selector ADRs (`two-vended-static-selectors-on-disjoint-inputs`, `allow-http-threaded-as-vended-selector-parameter`): the plan reuses the shared vended-storage policy, which conforms.

No objection on `[DESIGN_VIOLATION]`. Axis checked: the `LakekeeperCatalogClient` wrapper has one job: add generic tables to an Iceberg REST client. It keeps `lakehouse-catalog` free of Delta, Arrow, and Parquet (§ Constraints). The storage source of `DeltaTable::open` widens one seam instead of copying the Unity path. The format knowledge stays in plan-time loaded tables.
