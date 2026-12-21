# Code Review Findings: add-lakekeeper-file-tables

## Summary
- Files reviewed: 46
- Total findings: 3

`cargo test --workspace --lib` passed (exit 0, log `target/speq-review-unit.log`). The E2E suites were not run by this review.

## Findings

### crates/lakehouse-e2e/tests/e2e_lakekeeper/file_tables.rs

#### [VACUOUS_ASSERTION] The secret checks compare against another load's credential
- Location: `file_url_and_pushdown_sql_hold_no_secret`, the `load_generic_table_vended` call and the `token`, `access_key`, and `secret` assertions
- Issue: The test takes `s3.session-token`, `s3.access-key-id`, and `s3.secret-access-key` from its own `load_generic_table_vended` call, then checks that the scan's debug output, the `FILE_URL`s, and the `EXPLAIN VIRTUAL` SQL do not contain them. The same file states in `s3_file_url_expires_with_vended_credential` that "each load vends a fresh credential". So the scan signed with a different credential than the one the test looks for, and the token, access-key, and secret-key assertions pass whatever the scan leaks. Only the literal `X-Amz-Signature`, `X-Amz-`, and `Signature` checks test anything.
- Fix: In `file_url_and_pushdown_sql_hold_no_secret`, take the scan's real credential from the first returned `FILE_URL`: `token = query_params(url)["X-Amz-Security-Token"]` and `access_key = query_params(url)["X-Amz-Credential"]` up to the first `/`. Assert that the debug output and every `explain_virtual_sql` result contain neither value. Delete the `load_generic_table_vended` call and the `secret`, `token`, and `access_key` values taken from it. The parameter-name allow-list already proves that the URL carries no secret key.

### crates/lakehouse-engine/src/adapter/lakekeeper_generic.rs

#### [SPEC_DEVIATION] A SAS letter that is no permission gets the wrong reason
- Location: `admits_file_urls`, the `Some(letters) if ... is_ascii_lowercase()` arm
- Issue: The scenario "An ADLS file table whose SAS permits writes is refused" says that an `sp` value with a character that is not a SAS permission letter gets the reason that the SAS permissions cannot be read. The code accepts any lowercase ASCII letter as readable. So `sp=rz` is refused with "the vended SAS permits more than read and list (permissions 'rz')", which is the wrong reason. The table is still refused, so there is no security gap. No unit test covers this case.
- Fix: In `admits_file_urls`, treat `sp` as readable only when it is non-empty and every character is in the Azure SAS permission set `"racwdxyltfmeopi"`. Send every other value to the "cannot be read" arm. In `an_adls_file_table_whose_sas_permits_more_than_read_and_list_is_skipped` (`lakekeeper_generic_tests.rs`), add the case `("sv=2023-11-03&sr=d&sp=rz&sig=SECRETSIG", false)` and assert that its reason contains `cannot be read`.

### crates/lakehouse-engine/src/adapter/pushdown/scan_catalog.rs

#### [DEBUG_FORMAT_IN_USER_ERROR] The stale-note error prints a Rust enum name
- Location: `open_generic_table`, `format!("its declared columns no longer match its format {:?}", table.format)`
- Issue: The user-facing error shows the `Debug` name of `GenericFormat` (`Files`, `Delta`, `Parquet`). It is not the catalog's format string and not the note value (`files`, `delta`, `parquet`) that the user sees in Lakekeeper or in the identifier note.
- Fix: In `open_generic_table`, replace `{:?}` with a lowercase name from a `match table.format { GenericFormat::Delta => "delta", GenericFormat::Parquet => "parquet", GenericFormat::Files => "a file table" }`, so the reason reads, for example, `its declared columns no longer match its format delta`.
