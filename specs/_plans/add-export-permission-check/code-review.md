# Code Review Findings: add-export-permission-check

## Summary
- Files reviewed: 43
- Total findings: 5

## Findings

### crates/lakehouse-e2e/tests/e2e_lakekeeper/export_permission.rs

#### [UNTESTED_ERROR_PATH] No test covers the permission check of an appending writer
- Location: line 374, `export_permission_refuses_a_writer_after_the_grant_is_revoked`
- Issue: The scenario "Every writer asks Lakekeeper before it opens the table" covers every writer, but its test revokes `create` and reaches only the `create_table` check of `IcebergRestTarget::creating_session`. In `export_permission_append_needs_commit` the export call refuses the user before a writer starts, and in `export_permission_refuses_a_handwritten_writer_spec` the signature refuses the append. If `self.require_append(&session).await?` is deleted from `IcebergRestTarget::append` in `crates/lakehouse-engine/src/export/iceberg_rest.rs`, no unit or E2E test fails, and a revoked `modify` no longer stops a running append.
- Fix: In `export_permission.rs`, add the test `export_permission_refuses_an_appending_writer_after_the_grant_is_revoked` with the line `/// Scenario: Every writer asks Lakekeeper before it opens the table`. Create the target with `existing_table(&table)`, and grant `WRITER` only `modify` on `Scope::Table(&table)`. Record `Instant::now()`, run `CHECKED.export` in a scoped thread over the source `(SELECT DELAYED(ID) AS ID, LABEL FROM SOURCE_TABLE WHERE ID = 1)`, sleep `DELAY_SECONDS / 2`, call `authz_fixture().revoke(&mapped_principal(WRITER), <the modify grant>)`, and join. Assert that the error contains `lacks the action commit on table {table}`, that at least `DELAY_SECONDS` elapsed (which proves that the source was read, so the refusal came from the writer and not from the export call), and that `assert_unchanged` holds for the table.

#### [DUPLICATES_EXISTING] The unassumable-role CONNECTION password is copied again
- Location: lines 67-71, `unassumable` in `setup`
- Issue: The literal with `aws_assume_role_arn` `arn:aws:iam::000000000000:role/lk-perm`, `aws_sts_endpoint` `stack::closed_proxy_url_internal()`, and `..permission_password()` equals `unassumable_role` in `permission_setup` (`e2e_lakekeeper_test.rs`, line 1159). `e2e_lakekeeper/opa.rs`, line 522, holds a third copy over another base password. `specs/testing.md` § Test code requires the change that writes a further copy of a setup block to extract it.
- Fix: In `crates/lakehouse-e2e/tests/e2e_lakekeeper_test.rs`, add `fn with_unassumable_role(password: CatalogConnectionPassword) -> CatalogConnectionPassword`, which sets the two fields over `password`, with a one-line doc comment that says the role's STS endpoint is a closed port. Call it with `permission_password()` in `permission_setup` and in `export_permission.rs` `setup`, and with the `checked_password(...)` value in `opa.rs` `opa_check_refuses_an_unmappable_user_before_any_request`. Delete the three literals.

### crates/lakehouse-e2e/tests/e2e_local/export.rs

#### [DUPLICATES_EXISTING] A handwritten writer spec remains beside the new shared helper
- Location: lines 860-870, `export_errors_carry_no_connection_password`
- Issue: The test builds the writer spec JSON and the direct `SELECT` inline. `ExportRoute::writer_spec` and `ExportRoute::call_writer` in `common/e2e_harness.rs`, which this change adds, build the same spec and call. `specs/testing.md` § Test code requires one shared helper, so that a field added to the writer spec later edits one builder.
- Fix: In `export_errors_carry_no_connection_password`, replace the `writer_spec` JSON literal and the `forged_writer_call` `format!` with `let forged_writer_call = DIRECT.call_writer(&DIRECT.writer_spec(&new_table(), "create", "00ff"), "(SELECT 1 AS ID FROM DUAL)");`. Keep the comment above it and the assertion unchanged. Remove imports that become unused.

### crates/lakehouse-engine/src/export/export_tests.rs

#### [UNTESTED_FIELD] The signature test does not change the connection field
- Location: line 519, `changed` in `under_the_check_a_writer_runs_only_the_spec_the_hook_signed_for_its_user`
- Issue: The plan requires that a change of any field of a signed spec is refused. The case table changes `table`, `export_id`, `columns`, `mode`, `allow_http`, and `partition_by`, but not `connection`. That field matters when two CONNECTIONs hold the same password under different addresses: only the signed `connection` field keeps a spec signed for one from running through the other, because the key comes from the password alone.
- Fix: In `checked_writer`, add `.with_connection("OTHER_CREDS", checked_connection(token))` to the context, so a second CONNECTION with the same password is readable. Add `("connection", serde_json::json!("OTHER_CREDS"))` to `changed`.

### docs/security.md

#### [INCOMPLETE_SECURITY_LIMIT] The replay limit omits that the replayed call can carry other rows
- Location: line 209, "Replay of an own export"
- Issue: The text says that a user can run the generated `SELECT` again and that it appends to the table. The signature covers the exporting user and the writer spec, not the source rows (`SpecSigner::mac` in `crates/lakehouse-engine/src/export/signature.rs`). A user who holds a signed spec can therefore call the writer over any source with the same column names and append rows that the export never read. An operator who reads the current text expects only repeated rows.
- Fix: In `docs/security.md`, in the "Replay of an own export" bullet, replace the first two sentences with: "A user who can read the `SELECT` that Exasol generated for their own export can call the writer again with its signed writer spec, over the same or other source rows, because the signature does not cover the rows. The call appends to the table that export created, without `modify`, as long as the user holds `create` on the namespace and the CONNECTION password is unchanged."
