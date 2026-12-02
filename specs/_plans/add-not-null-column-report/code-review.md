# Code Review Findings: add-not-null-column-report

## Summary
- Files reviewed: 8
- Total findings: 2

## Findings

### crates/lakehouse-engine/src/adapter/catalog_client_tests.rs

#### [PLAN_TEST_COVERAGE_GAP] The listing test omits the Glue Hive kind and the real Iceberg refusal path
- Location: `build_listing_virtual_tables_reports_not_null_only_for_non_nullable_unrefused_notes`
- Issue: Plan Task 3 lists seven column kinds for this test. It has no Glue Hive column (`ColumnSourceType::Glue`), which goes through `catalog_declaration::declare`, a different branch of `declare_columns` from Unity. The "Iceberg refused-required" case is a hand-written pre-encoded note on a `ColumnSourceType::Parquet` column, so it runs the direct-storage `(Some(note), _)` branch and never `iceberg::declaration`. The refusal that a real required Iceberg column gets from `first_refused_member` or a bad `initial_default` is never exercised. The hand-written JSON also ties the test to the field encoding of `LogicalField`.
- Fix: In that test, add a fourth `listing(TableFormat::Parquet, ...)` case whose column is `CatalogColumn::new("g", ColumnSourceType::Glue { .. })` built the way `format_tests.rs`'s `glue_catalog_table` builds a Glue column, and expect `vec![None]`. Replace `refused_required` with `iceberg_column(&NestedField::required(3, "g", <a type first_refused_member refuses>).into())`. If no primitive type is refused, keep the pre-encoded case but build its note with `ColumnDeclaration { source_type: LogicalField { nullable: false, ..nullable_field("g", "utf8") }, partition: None, refused: Some("unread type".into()) }.encode()` and label it a direct-storage note.

### docs/catalogs.md

#### [DOC_INCONSISTENT_WITH_SPEC] The Iceberg bullet does not say that a refused required column stays nullable
- Location: the Iceberg "What takes effect at `REFRESH`" list, the new bullet after "A column declared required that the source makes optional ..."
- Issue: The spec scenario says a refused column is reported nullable whatever its source declares. The Unity Delta bullet states this ("A refused column and every Parquet column stay nullable"). The Iceberg bullet, which also covers Glue Iceberg, does not, although an Iceberg declaration of a refused required column carries `nullable: false`.
- Fix: In `docs/catalogs.md`, change the Iceberg bullet to "A required column is declared `NOT NULL` in Exasol, so `SYS.EXA_ALL_COLUMNS` shows `COLUMN_IS_NULLABLE = FALSE`. A refused column stays nullable. A source change to optional takes effect at `REFRESH`."
