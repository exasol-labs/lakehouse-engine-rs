# Code Review Findings: add-lakekeeper-generic-tables

## Summary
- Files reviewed: 53
- Total findings: 7

## Findings

### crates/lakehouse-engine/src/adapter/pushdown/format/delta_replay.rs

#### [MISCLASSIFIED_STORAGE_FAILURE] A failed checkpoint read becomes a kernel refusal, so CREATE skips the table instead of failing
- Location: `is_storage_failure`, and its use in `DeltaSnapshot::open_ungated`
- Issue: Only `KernelError::ObjectStore` (other than `NotFound`), `IOError`, and `Reqwest` count as storage failures. Everything else becomes `OpenError::Refused`, and `declare_from_storage` turns that into a `SKIPPED_TABLES` entry. delta_kernel 0.30.1 reads checkpoint Parquet files through the Parquet reader, so a failed object-store read there (403 from a vended credential that does not cover the file, or a transient error after retries) arrives as `KernelError::Parquet(ParquetError::External(..))`. A wrapped error can also arrive as `KernelError::GenericError { source }`. Both are classified `Refused`, and the table is skipped. The spec says "the request SHALL fail ... when a Delta table's log cannot be read from storage". This is inferred from the kernel's error enum (`error.rs`: `Parquet(#[from] ParquetError)`, `GenericError { source: Box<dyn Error> }`). It was not reproduced live. The existing tests cover only a failed log listing, which surfaces as `ObjectStore`.
- Fix: In `is_storage_failure`, also return `true` for `KernelError::Parquet(ParquetError::External(source))` and `KernelError::GenericError { source }` when `source` downcasts to `object_store::Error` (excluding `NotFound`), `std::io::Error`, or `reqwest::Error`. In `crates/lakehouse-engine/src/adapter/pushdown/format/delta_table_tests.rs`, add a test over a vendored fixture that has a checkpoint. Wrap the store so that `get` of the `.checkpoint.parquet` object returns `object_store::Error::PermissionDenied`, and assert that `declare_from_storage` returns `Err` and not `DeltaDeclaration::Refused`.

### crates/lakehouse-catalog/src/lakekeeper.rs

#### [UNTESTED_ERROR_PATH] The absent-prefix refusal has no test
- Location: `generic_tables_url`, the `prefix.is_empty()` branch
- Issue: The spec scenario "A catalog without the generic-table API fails the request" requires an error stating that `/v1/config` names no warehouse prefix. The plan names the unit test `generic_listing_needs_a_prefix`, but `lakekeeper_tests.rs` has no test that reaches this branch. No E2E test reaches it either.
- Fix: In `crates/lakehouse-catalog/src/lakekeeper_tests.rs`, add `generic_listing_needs_a_prefix`. Start the `spawn_server` catalog with a `/v1/config` answer that has no `prefix` override, call `list_lakekeeper_tables`, and assert two things: the error contains `names no warehouse prefix`, and the server recorded no request to a `/lakekeeper/v1/` path.

### crates/lakehouse-catalog/src/vended.rs

#### [DUPLICATED_LOGIC] `resolve_vended_storage_in` re-implements `vended_credential_config`
- Location: `resolve_vended_storage_in` (the `storage_credentials.and_then(covering_credential).unwrap_or(config)` expression) and `vended_credential_config`
- Issue: The rule that picks the covering credential or falls back to `config` now exists twice. A change to one copy would make the Iceberg and generic-table paths pick different credentials.
- Fix: Change `vended_credential_config` to take `(config: &HashMap<String, String>, storage_credentials: Option<&[StorageCredential]>, location: &str)`. Call it from `resolve_vended_storage_in`, and at the line-68 caller pass `&answer.config, answer.storage_credentials.as_deref(), location`.

### crates/lakehouse-engine/src/adapter/table_identity.rs

#### [DUPLICATED_LOGIC] The list of note formats is written twice
- Location: `GenericFormat::of_catalog` and the `generic` arm of `read_identifier`
- Issue: Both spell out `[GenericFormat::Delta, GenericFormat::Parquet]`. A third format added to only one of them would be written into notes but refused when read, or the reverse.
- Fix: Add `const ALL: [GenericFormat; 2] = [Self::Delta, Self::Parquet];` to `GenericFormat`, and add `fn of_note(value: &str) -> Option<Self>` that matches `as_str()` exactly. Use `Self::ALL` in `of_catalog`, and replace the inline array in `read_identifier` with `value.as_str().and_then(GenericFormat::of_note)`.

### docs/catalogs.md

#### [MISSING_DOC] The grant that a generic table needs for vended credentials is not documented
- Location: section "Lakekeeper generic tables (`CATALOG_KIND = 'LAKEKEEPER'`)"
- Issue: Plan Impact and direction D11 require `catalogs.md` to state that the CONNECTION's identity needs `select` (`read_data`) on each exposed generic table, or on its namespace or warehouse, because Lakekeeper vends credentials only to a caller with data permissions. D15 adds that such a table fails CREATE, REFRESH, and SET PROPERTIES, and that `TABLE_EXCLUDE` hides it. The section states neither.
- Fix: Add this bullet after "Vended credentials only." in that section: "**Grant.** The CONNECTION's identity needs `select` on each generic table it exposes, or on the table's namespace or warehouse. Lakekeeper vends a generic table's credentials only to a caller that can read its data. Without the grant, `CREATE`, `REFRESH`, and `SET PROPERTIES` fail and name the table. Hide such a table with `TABLE_EXCLUDE`."

#### [STALE_DOC] The introduction still says the adapter has four catalog kinds and does not list `LAKEKEEPER`
- Location: lines 7 to 12
- Issue: "The adapter reaches a catalog through one of four catalog kinds", and the list that follows omits the new kind.
- Fix: Change "four" to "five", and after the Iceberg REST bullet add: "- A **Lakekeeper catalog** (`CATALOG_KIND = 'LAKEKEEPER'`) for Iceberg tables plus Lakekeeper's Delta and Parquet generic tables. See [Lakekeeper generic tables](#lakekeeper-generic-tables-catalog_kind--lakekeeper)."

### crates/lakehouse-e2e/tests/common/lakekeeper.rs

#### [PASS_THROUGH] `management_base_url` only forwards to `management_base`
- Location: `management_base_url`, lines 69 to 72
- Issue: The function adds a public name and does nothing else. `management_base` is `pub(super)` only so that this wrapper can exist.
- Fix: Make `management_base` `pub`, delete `management_base_url`, and in `crates/lakehouse-e2e/tests/e2e_lakekeeper/generic_tables.rs` (line 680 and its import) call `management_base()` instead.
