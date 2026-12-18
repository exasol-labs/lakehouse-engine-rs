# Plan Review Findings: add-lakekeeper-file-tables

## Summary
- Axes checked: 4/4
- Total findings: 7 (Blockers: 0, Findings: 7)
- Intent Fidelity blockers: 0

## Intent Fidelity
no objection — axis checked. Each PR #778 review point traces to an artifact:
- No `FILE_URL_EXPIRY`: the `vs-properties` deltas are deleted, and no artifact names the property. Interview "How long should a URL stay valid?", D5, and the spec Background ("lives as long as the vended credential") hold the rule.
- Read-only ADLS SAS: Interview, D6, and the spec scenario "An ADLS file table whose SAS permits writes is refused" (skip at CREATE/REFRESH, refuse at query time).
- No broadcast pair with a file table: Interview, D11, the spec THEN "no broadcast pair SHALL include a file table, in either direction", and plan.md § Implementation Notes.
- `last_modified` in the listing seam: D2, and the `parquet-directory-seam-file-listing` delta ("every listed file SHALL carry its size and last-modified instant").
- ADLS URL from the file URI: D10, and the ADLS scenario THEN.
- Azure E2E test of a nested `FILE_URL`: `adls_file_url_reads_a_nested_file`, on the `scans/2026/a.pdf` key.
- query-guide bullet: plan.md § Impact quotes "Neither table is a file table."

The original ask (one row per file, a scalar UDF opens the URL) and the path filter and Rust recipe are kept. No extra scope found.

## Feasibility

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Scenario Coverage (rows "An ADLS file table's URL carries the vended SAS" and "An ADLS file table whose SAS permits writes is refused"); intent.md D14
- Issue: the Azure suite has no `select`-only principal today. `AzureFixture::provision` (`crates/lakehouse-e2e/tests/e2e_azure_test.rs`) builds its vended CONNECTION from `lakekeeper::keycloak_client_credentials_token()`, the operator, whose SAS D14 reports as `sp=rawdl`. Under the new refusal rule, that existing vended arm cannot read a file table. The grant helpers (`AuthzFixture`, `set_assignments` in `crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs`) are used only by the Lakekeeper suite. The plan does not say how the Azure test gets a principal that holds only `select` on the ADLS warehouse. D14's probe shows the setup can work, but the plan does not name the steps. The refusal row also tests only the CREATE skip ("the same warehouse read by the operator principal"). The spec's second WHEN, a query on a table listed under a read-only principal whose SAS later permits writes, has no test.
- Fix: in plan.md § Scenario Coverage, state that the Azure test registers a second Keycloak principal through the `lakekeeper_authz` helpers, grants it only `select` on the vended warehouse's namespace, and builds the file-table CONNECTION from its token. Extend `adls_file_table_with_writable_sas_is_refused` so that it also creates the virtual schema under the read-only CONNECTION, switches the CONNECTION to the operator with `ALTER CONNECTION`, and asserts that the query fails with the reason.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Context ("Issue: (#TBD). AGENTS.md requires a human-opened issue before implementation.")
- Issue: the next step is `/speq:implement-pr`. `AGENTS.md` § Workflow says the implementing commit references the issue (`Closes #<n>`), and "If no issue exists, ask for one." No issue exists yet, so the implementation commit cannot meet the rule.
- Fix: before implementation, ask the user to open the issue. Then replace `(#TBD)` in plan.md § Context with it.

#### [NFR_IGNORED] FINDINGS
- Location: plan.md § Impact (Security bullet); catalog/lakekeeper-file-tables/spec.md § Scenario: FILE_URL and the pushdown SQL never expose a signing secret
- Issue: carried over from the earlier review and still not covered. (1) Revocation: the permission check (`LAKEKEEPER` or `OPA_TRINO`) runs once, at query time. A URL that was already handed out keeps working after a grant is revoked, until the vended session ends. On ADLS this is about an hour (D10). `docs/security.md` must state this, but plan.md lists only "bearer URLs". (2) Debug output: no step states that the scan's `%udf_debug_level` telemetry, or an error, holds no `FILE_URL` and no unsealed SAS. The scan now holds plaintext SAS strings and signed URLs.
- Fix: in plan.md § Impact, extend the `docs/security.md` item with "a URL keeps working after its grant is revoked, until the vended credential expires". In the spec scenario, add a THEN: "the scan's debug output and every error MUST NOT contain a `FILE_URL`, a SAS, or a session token".

## Requirement Quality

#### [REQUIREMENT_CONFLICT] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Background (ADLS bullet, "a scoped exception to vended credentials travelling only inside the sealed envelope"); recorded `storage-access/scan-spec-credential-reference` § Background ("A vended or assumed-role session credential appears only inside the sealed envelope.")
- Issue: the new Background names an exception only for the ADLS SAS. The S3 `FILE_URL` also carries the vended session token in plaintext (`X-Amz-Security-Token`). architecture.md § Constraints states this ("an S3 presigned `GET` carrying the vended session token"), but the feature spec does not. Without a delta, the recorded spec keeps a sentence that both backends contradict, and the plan does not change that spec.
- Fix: in the feature spec Background, make the exception cover both backends: the S3 URL carries the vended session token, and the ADLS URL carries the vended SAS. Add a CHANGED delta for `storage-access/scan-spec-credential-reference` § Background that limits the sentence to the scan spec and returned SQL, and that points to `catalog/lakekeeper-file-tables` for the `FILE_URL` exception.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: intent.md D12; catalog/lakekeeper-file-tables/spec.md § Scenario: A generic table of another format is listed as a file table ("`FILE_SIZE DECIMAL(18,0)`")
- Issue: carried over from the earlier review and still open. D12 gives the logical type of the three text columns only. `scan-types/type-mapping` maps `Int64` to `DECIMAL(20, 0)`, so a natural `int64` tag declares a different type than the spec. The type of `FILE_SIZE` also decides how the partition predicate compares `FILE_SIZE < n` (`file-pruning/partition-predicate-declared-types` compares decimals exactly).
- Fix: in D12, name the `LogicalField` type of `FILE_SIZE` (`decimal128(18,0)`) and of `LAST_MODIFIED` (a microsecond timestamp with no zone). State that the scan builds those Arrow types from `FileEntry::size` and from the partition value.

#### [COMPLETENESS_GAP] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario: A file table returns one row per file with a URL that reads it
- Issue: only the ADLS unit test covers a key that needs percent-encoding (plan.md: "a key holding a space, `#`, and non-ASCII"). The row scenario does not. `FileEntry::path` is a URL reference that decodes to the raw key, so `FILE_PATH` can show the encoded form. An S3 presign of a key that was encoded once already gives a URL that returns 404. No step catches either fault.
- Fix: add `my scan#1 é.pdf` to the scenario's GIVEN. Add THENs that `FILE_PATH` holds the raw key and that a `GET` of its `FILE_URL` returns the file's bytes.

#### [COMPLETENESS_GAP] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario: An S3 FILE_URL expires with its vended credential, and § Scenario: An ADLS file table whose SAS permits writes is refused; intent.md D5, D6
- Issue: two boundary inputs have no behavior. (1) D5 starts the lifetime at signing time and ends it at the vended expiry. A shard that runs after that expiry gives a lifetime of zero or less, and SigV4 needs `X-Amz-Expires` of at least 1. (2) D6 reads the `sp` field. A vended SAS with no `sp`, or with an `sp` that cannot be read, has no stated outcome.
- Fix: in D5 and the S3 scenario, state the result when the expiry is at or before signing time. For example, the query fails with an error that names the table and says the vended credential expired. In D6 and the refusal scenario, state that a SAS with no readable `sp` is refused like a writable one.

## Design Depth
- [DESIGN_VIOLATION] no objection — axis checked. D3 now names the selector after the mode (`file_list: Option<FileListLeg { url_expires_at_ms }>`), which is format-neutral and sits beside `partition_columns`. This keeps the `ScanSpec` neutrality rule in `AGENTS.md`. The file-list source reuses DataFusion's partition columns and one `MemTable`, so filters, top-N, and aggregates keep one execution path. The S3 signer reuses `s3_builder` and is not a parallel builder.
- [ARCHITECTURE_DRIFT] no objection — axis checked. BASE `7d98e6d0…` matches `git hash-object specs/architecture.md`. A diff against the current file shows only file-table edits. Those edits are in § Components (vs-adapter, format-readers, table-identity, datafusion-scan, scan-object-store), § Data Flow (fixed columns, signed URLs through `ctx.emit_batch`, the consumer-UDF fetch), § Interfaces (`format: "files"`), § Constraints (the bearer-URL exception and the ADLS refusal), and § External Dependencies (S3 and ADLS reached by user UDFs). Each plan.md fact about a component or boundary is in the delta, and the earlier review's stale-base blocker is fixed.
- [ADR_CONFLICT] no objection — axis checked. The ADRs in `specs/_decision/` that mention credentials or broadcast are 047, 053, 057, 064, 066, 084, 089, and 448. `057-fix-broadcast-join-per-side-storage-credentials` does not apply, because no file table is broadcast. `plan-visibility-execution-privilege-split` (089) holds: the plan text still shows no URL, and a URL is result data that a reader gets only through an executed plan. `partition-columns-via-datafusion-native-mechanism` and `pruning-paths-share-one-parsed-filter` are reused as they are written.
- [ADR_OVERPROMOTION] no objection — axis checked. intent.md has no `ADR: yes` direction.
