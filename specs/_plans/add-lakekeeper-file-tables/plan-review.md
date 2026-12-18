# Plan Review Findings: add-lakekeeper-file-tables

## Summary
- Axes checked: 4/4
- Total findings: 11 (Blockers: 3, Findings: 8)
- Intent Fidelity blockers: 0

## Intent Fidelity
no objection — axis checked: the revision "expose a FILE_URL with a presign url, instead of chunks in base64 ... a scalar UDF that just opens a url" is carried through. No artifact except the rejected-option line in `intent.md` names chunks, base64, or a SET UDF. `plan.md` § Summary, the five fixed columns (Interview: "path, size and last_modified, content_type, plus the file URL"), scan-side signing, `FILE_URL_EXPIRY` with default 3600, ADLS by URL plus vended SAS, path filter pushdown, and the Rust recipe in `docs/file-tables.md` each trace to an interview answer. No extra scope found.

## Feasibility

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Implementation Notes ("S3 URLs come from `AmazonS3::signed_urls` over the store the sealed credential resolves")
- Issue: the scan never holds a concrete `AmazonS3`. `build_undecorated_store` in `crates/lakehouse-engine/src/scan/object_store.rs` (about lines 174-213) builds it and erases it at once to `Arc<dyn ObjectStore>` through `apply_admission_limit`, and every public builder returns the erased type. `Signer` is implemented on `AmazonS3` only (object_store 0.14.2 `src/aws/mod.rs:111`), so the signer needs a new builder path. That path has to keep the endpoint, path-style, `ALLOW_HTTP`, and DNS-cache settings of `s3_builder`, or the URL points at a host the scan never reads from.
- Fix: in plan.md § Implementation Notes, name a new scan-object-store function that returns the concrete `AmazonS3` from the same `s3_builder(storage, bucket, ...)` call the reader uses. Add "signs file-table URLs" to the scan-object-store component line in the architecture delta.

#### [NFR_IGNORED] FINDINGS
- Location: plan.md § Impact (Security bullet); intent.md D6
- Issue: the plan states that `FILE_URL` is a bearer credential, but not what that does to access control. With `permission_check` set to `LAKEKEEPER` or `OPA_TRINO`, the adapter checks the user once, at query time. A URL already handed out keeps working after the grant is revoked, until `FILE_URL_EXPIRY` (up to 604800 s) or the vended session ends. On ADLS it works until Lakekeeper's SAS ends. Two load-bearing claims are also unchecked: that Exasol's query cache never serves a virtual-schema result with old or already-expired URLs, and that the scan's `%udf_debug_level` telemetry never logs a signed URL or the unsealed SAS.
- Fix: add a direction to intent.md that states the revocation gap and puts it in `docs/security.md`. Verify against live Exasol whether query-cache results can include a file-table query, and record the result as a direction. Add a THEN to "FILE_URL and the pushdown SQL never expose a signing secret" that the scan's debug output holds no `FILE_URL` and no SAS.

## Requirement Quality

#### [COMPLETENESS_GAP] BLOCKER
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario: An ADLS file table's URL carries the vended SAS; plan.md § Scenario Coverage (row "An ADLS file table's URL carries the vended SAS", Unit)
- Issue: the scenario's THEN "an HTTP `GET` of it SHALL return the object's bytes until the vended SAS expires" is I/O against real Azure. The only planned proof is the unit test `adls_file_url_appends_the_vended_sas`, and the manual row says "unverified until such a warehouse exists". `specs/testing.md` § Coverage rule: "Every scenario in a feature spec has at least one E2E test ... A unit test alone proves a scenario of pure computation with no I/O." So the ADLS behavior the user asked for ("I want compatibility with ADLS") ships with no test. Two of its assumptions are unchecked: that Lakekeeper's directory SAS (`BlobSharedAccessSignature` with `BlobSignedResource::Directory` and `signed_directory_depth`, in `crates/lakekeeper/src/service/storage/az/mod.rs`) authorizes a `GET` of a nested blob on the endpoint the plan picks, and that it does so for the directory depth of nested keys such as `scans/b.PNG`.
- Fix: choose one option and write it into plan.md. Option 1: add an E2E test that registers a Lakekeeper warehouse on the Azure suite's ADLS account and fetches a nested `FILE_URL` from a UDF. Option 2: split the scenario. Its pure-computation part (URL = blob URL of the key + `?` + vended SAS) stays proven by the unit test. The `GET` claim moves to an intent.md direction that names it unverified, with a `(#TBD)` follow-up for a Lakekeeper-on-ADLS stack listed in plan.md § Context.

#### [COMPLETENESS_GAP] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario: A file table returns one row per file with a URL that reads it, and § Scenario: An ADLS file table's URL carries the vended SAS
- Issue: no step covers object keys that need percent-encoding: a space, `#`, `?`, `%`, `+`, or non-ASCII. The ADLS URL is composed by hand (D10), so a raw key breaks it. `FileEntry::path` is "a URL reference that decodes once to the raw key" (`scan/spec.rs:766`), so `FILE_PATH` can show the encoded form instead of the key unless the spec pins it.
- Fix: add a file such as `my scan#1 é.pdf` to the GIVEN of the row scenario. Add THENs that `FILE_PATH` holds the raw key, that the `GET` of its `FILE_URL` returns its bytes, and that the ADLS URL percent-encodes each path segment. Add that key to the ADLS unit test.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario: A generic table of another format is listed as a file table ("`FILE_SIZE DECIMAL(18,0)`"); intent.md D12
- Issue: `scan-types/type-mapping` maps `Int64 / UInt32 / UInt64` to `DECIMAL(20, 0)`. D12 names the logical type of the text columns but not of `FILE_SIZE`, so the declaration, the plan-time comparison type, and the scan's conversion from the `u64` size are not pinned. A tag of `int64` would declare `DECIMAL(20,0)` and contradict the spec.
- Fix: extend D12 with the `LogicalField` type of `FILE_SIZE` (for example `decimal128(18,0)`) and of `LAST_MODIFIED` (microsecond timestamp, no zone), and state that the scan builds that Arrow type from `FileEntry::size`.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario: A file table answers every pushdown shape as a native copy does ("MUST NOT be a join's broadcast dimension"); intent.md D11; plan.md § Implementation Notes ("never broadcast-eligible")
- Issue: "never the broadcast dimension" still lets the Iceberg leg be broadcast into the file table's fan-out, so the file-list source is the sharded side of a scan join. "never broadcast-eligible" forbids any pair that holds a file table. The two readings need different scan code, a `JoinSpec` whose sharded leg has no Parquet scan, and different `EXPLAIN VIRTUAL` assertions.
- Fix: choose one reading in D11, the spec THEN, and plan.md. If any pair with a file table is ineligible, write "a pair that holds a file table SHALL NOT be broadcast in either direction". Then make `file_table_matches_native_copy_under_every_shape` assert that neither leg is broadcast.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario: An ADLS file table's URL carries the vended SAS ("the HTTPS URL of `a.pdf` in the table's filesystem"); intent.md D10 ("blob endpoint URL")
- Issue: the spec does not name the endpoint (`blob` or `dfs`). It also leaves open the host for a non-public cloud or an Azurite endpoint that the vended config or `ALLOW_HTTP` selects. Lakekeeper signs a Blob-service SAS. A unit test cannot pin "the HTTPS URL".
- Fix: state in the spec THEN the exact shape, `https://<account>.blob.<endpoint suffix>/<filesystem>/<percent-encoded key>?<SAS>`, and where the account, suffix, and filesystem come from in the sealed ADLS backend. Say whether an `http` endpoint under `ALLOW_HTTP` yields an `http` URL.

## Design Depth

#### [ARCHITECTURE_DRIFT] BLOCKER
- Location: architecture.md (`<!-- BASE: cb3b3367... -->`, § Components)
- Issue: the delta was written against a stale base. `git hash-object specs/architecture.md` is now `7d98e6d0d23bb98d5e258976fdf0bcda62c5dd48`, changed by `34a5fbc7 refactor(pushdown): refactor pushdown virtual tables (#774)`. The Components block omits the `virtual-table (crates/lakehouse-engine/src/adapter/virtual_table.rs)` component and restores the old pushdown-planner text ("reads each involved table's catalog identifier from its identifier note and its declared schema from its column notes" instead of "takes each involved table's catalog identifier and declared columns from the table's virtual table"). A CHANGED block replaces the whole section, so recording would delete the #774 architecture.
- Fix: copy the current § Components, § Data Flow, and § Interfaces from `specs/architecture.md`, then apply only the file-table edits again. Set BASE to `7d98e6d0d23bb98d5e258976fdf0bcda62c5dd48`.

#### [ARCHITECTURE_DRIFT] BLOCKER
- Location: architecture.md (no § Constraints or § External Dependencies block); plan.md § Impact (Security bullet); intent.md D10
- Issue: plan.md and D10 change two architecture facts that the delta does not cover. (1) § Constraints says "Storage credentials reach the scan UDF only as a CONNECTION name or a sealed envelope". Now the scan emits credentials in result rows: an S3 session token in each `FILE_URL`, and on ADLS the vended SAS, which lists and reads the whole table directory. D10 calls this "a scoped exception to vended credentials travelling only sealed". (2) § External Dependencies lists S3 and ADLS only for "Parquet data files and table metadata files". Object storage is now also reached directly by user UDFs that fetch `FILE_URL`, outside the engine and its proxy settings. The § Data Flow line "a file table's rows come from its file list and read no object" does not show that signed URLs leave through `ctx.emit_batch` to Exasol and on to consumer UDFs.
- Fix: add a CHANGED § Constraints block (copied from the current file) with a line stating the bearer-URL exception and its ADLS SAS scope. Add a CHANGED § External Dependencies block that extends the S3 and ADLS entries with "files a file table lists, fetched by user UDFs through `FILE_URL`" and the failure impact. Extend the `LAKEHOUSE_SCAN` Data Flow line with the signed URLs leaving the scan.

#### [DESIGN_VIOLATION] FINDINGS
- Location: intent.md D3; plan.md § Implementation Notes (`file_url_expiry_secs: Option<u64>`)
- Issue: information hiding. One field holds two decisions: the URL lifetime, and whether the leg is a file-list leg. On ADLS the expiry "has no effect" (D10), yet it must still be set, or the leg reads as a Parquet scan. A future change to either decision (a default expiry sent as `None`, or a mode without a URL) changes the other without notice.
- Fix: in D3, name the field after the mode it selects, for example `file_list: Option<FileListLeg { url_expiry_secs }>`, a format-neutral leg kind. Or state in D3 that `Some` is the selector on every backend, including ADLS, and that the adapter always sends the resolved value, never `None`, for a file table.

`[ADR_CONFLICT]` — no objection, axis checked: the ADR digest was grepped for credential, sealed, broadcast, partition, and pruning ADRs. `partition-columns-via-datafusion-native-mechanism` and `pruning-paths-share-one-parsed-filter` are reused as written. `plan-visibility-execution-privilege-split` says "Future per-user authorization must preserve both gates". A `FILE_URL` holder reads files without either gate (`EXECUTE ON SCRIPT`, the connection grant), so the plan touches that consequence, but the ADR's decision (plan text is not secret, plan execution is guarded) still holds.

#### [COMPLETENESS_GAP] FINDINGS
- Location: docs impact list in plan.md § Impact
- Issue: a project rule is missed. `AGENTS.md` says "A change that pushes down more, or changes which joins are broadcast, also updates the rules in `query-guide.md`". This plan adds pushdown over file tables and excludes them from broadcast, but the docs list omits `docs/query-guide.md`.
- Fix: add `docs/query-guide.md` to plan.md § Impact, with the rule that a file table is never broadcast and that filters on `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, and `CONTENT_TYPE` prune files. In `docs/security.md`, state that `FILE_URL` is outside the two-gate model of that ADR.

No `ADR: yes` directions exist in intent.md, so `[ADR_OVERPROMOTION]` — axis checked: none to check.
