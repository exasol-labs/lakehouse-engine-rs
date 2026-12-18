# Plan Review Findings: add-lakekeeper-file-tables

## Summary
- Axes checked: 4/4
- Total findings: 11 (Blockers: 4, Findings: 7)
- Intent Fidelity blockers: 1

## Intent Fidelity

Checked: the user's request (list files from Lakekeeper generic tables, read them in the engine, process them in Exasol by UDF) against every `## Interview` answer. The file list from the engine's listing, chunked base64 rows, the column set, the `FILE_CHUNK_SIZE` default, every non-tabular format as a file table, path filter pushdown, the Rust recipe, and the empty-file row are all carried into the spec deltas. One extra conflicts with an interview answer.

#### [SCOPE_CREEP] BLOCKER
- Location: intent.md § Directions [D10]; plan.md § Implementation Notes ("With `CHUNK` unprojected it fetches nothing")
- Issue: The interview rejected this work. `## Interview` records "Rejected: skipping content reads when no chunk column is projected". D10 says "the scan fetches no bytes for it", and the implementation note says "With `CHUNK` unprojected it fetches nothing". The plan builds an optimization the user ruled out of scope.
- Fix: In intent.md, delete the second clause of D10 and keep only "A query that projects no `CHUNK` still yields one row per chunk". In plan.md § Implementation Notes, delete the sentence "With `CHUNK` unprojected it fetches nothing." If the session wants the optimization anyway, ask the user first and record the answer in `## Interview`.

## Feasibility

#### [HIDDEN_DEPENDENCY] BLOCKER
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario "A generic table of another format is listed as a file table"; plan.md § Implementation Notes ("declares a file table's seven columns as fixed `LogicalField`s")
- Issue: The spec declares `FILE_PATH VARCHAR(2048) UTF8`, `CONTENT_TYPE VARCHAR(255) UTF8`, and `CHUNK VARCHAR(2000000) ASCII`. A `LogicalField` carries only an `arrow_type` tag, and `types/mapping.rs` maps every string tag (`utf8`, `large_utf8`) to `VARCHAR(2000000)` UTF8 (`arrow_to_exasol_type`, `arrow_type_from_tag`). No tag yields a bounded `VARCHAR(n)` or an `ASCII` character set. `DECIMAL(18,0)` is reachable through `decimal128(18,0)`. The plan therefore needs a type-mapping change, which neither plan.md, the architecture delta (type-mapping component), nor a `scan-types/type-mapping` delta mentions. The scan's declared-output coercion (ADR `declared-output-column-single-authority-emit-type`) must also accept the new declarations.
- Fix: Choose one. (a) Add an implementation note and a `scan-types/type-mapping` spec delta that say how a fixed column declares a bounded `VARCHAR(n)` and the `ASCII` set, and add the type-mapping change to the architecture delta § Components. (b) Change the spec to the types the current mapping produces (`VARCHAR(2000000) UTF8` for the three strings), and update the scenario and the manual test.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: intent.md § Directions [D4]; plan.md § Verification (`a_changed_object_fails_the_scan` on an in-memory store)
- Issue: D4 relies on every storage backend to honor `If-Match` (or `If-Unmodified-Since`) on a ranged `GET`: SeaweedFS in the Lakekeeper E2E stack, AWS S3, and ADLS Gen2. Only an in-memory object store tests the behavior. A backend that ignores the header returns mixed versions without error, and a backend that rejects it fails every file-table read.
- Fix: Add a direction that states the assumption and names the backends. Add one E2E step in `file_tables.rs` that overwrites an object between planning and scanning on the SeaweedFS stack, or record the backends that are not verified in § Verification.

#### [NFR_IGNORED] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario "A file table answers every pushdown shape as a native copy does" (inner join); § Scenario "A file table returns each file as base64 chunks" ("MUST NOT hold a whole file in memory")
- Issue: A file table that is the smaller leg of an inner join becomes the broadcast dimension. Every node then builds a hash table of all its rows, `CHUNK` included, so every file is held in memory. The dimension's size is judged by raw file bytes against `JOIN_BROADCAST_MAX_BYTES`, while base64 holds 4/3 of that. This contradicts the "MUST NOT hold a whole file in memory" step and the memory bound of Core Capability 4.
- Fix: Add a direction that states how a file table behaves as a broadcast dimension: either it is never the dimension (it takes the fan-out or the unaccelerated fallback), or its byte size counts as the base64 size and the "MUST NOT hold a whole file in memory" step is limited to the row scan. Add the matching step to the join scenario.

## Requirement Quality

#### [REQUIREMENT_CONFLICT] BLOCKER
- Location: plan.md § Implementation Notes ("lists the base location through the Parquet directory seam's plain listing step with an any-depth any-name pattern ... keeping zero-length objects"); recorded spec `direct-storage/parquet-directory-seam-file-listing`
- Issue: The recorded seam spec says the seam "applies one of two file patterns", that "under both patterns ... a zero-length object, SHALL NOT be a data file", and that "the pattern SHALL be an internal parameter: direct storage and Unity Parquet pass Parquet-at-any-depth, Glue passes any-direct-child". The plan adds a third pattern, a third caller, and an exception that keeps zero-length objects, with no delta for that feature. The file-table spec only notes the difference ("unlike the Parquet seam").
- Fix: Add a CHANGED delta for `direct-storage/parquet-directory-seam-file-listing` that adds the any-depth any-name pattern, names the file-table caller, and states that this pattern keeps zero-length objects. Or change the implementation note so that the file-table reader does its own listing, and state which rules of the seam it copies.

#### [COMPLETENESS_GAP] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario "A file changed after planning fails the query"; plan.md § Implementation Notes ("A precondition failure or a short read becomes the `changed after the query was planned` user error")
- Issue: The scenario covers an object that is "overwritten or deleted". A `GET` of a deleted object answers 404 (`NotFound`), not a precondition failure, so the implementation note maps only two of the three outcomes to the error.
- Fix: In plan.md § Implementation Notes, add "a not-found answer" to the outcomes that become the `changed after the query was planned` error, and add a deleted-object case to `a_changed_object_fails_the_scan`.

#### [COMPLETENESS_GAP] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario "A file table returns each file as base64 chunks" and § Scenario "An empty file reads as one row with a NULL chunk"
- Issue: The file table keeps zero-length objects. S3 consoles and some tools write zero-length directory markers (keys that end in `/`). The spec does not say whether such a marker becomes an empty file row with a `FILE_PATH` that ends in `/`.
- Fix: Add a step to the empty-file scenario: an object whose key ends in `/` SHALL be absent (or SHALL be listed, if that is the choice), and add the marker to the fixture.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: intent.md § Directions [D5]; vs-properties/property-value-validation/spec.md; plan.md § Manual Testing ("SET FILE_CHUNK_SIZE = '1500000'" fails)
- Issue: D5 says "1499997 is the largest size whose base64 text (1999996 characters) fits a `VARCHAR(2000000)` cell". Base64 of n bytes is 4 × ceil(n / 3) characters, so 1499998, 1499999, and 1500000 bytes all encode to exactly 2000000 characters, which fit. The stated reason does not produce the stated bound.
- Fix: Either raise the maximum to 1500000 in D5, the property-value-validation delta, and the manual test (which then uses `'1500001'`), or keep 1499997 and change D5 to the actual reason for it.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: catalog/lakekeeper-file-tables/spec.md § Scenario "A filter on a file attribute drops files before any file is read"
- Issue: The step says "evaluating the filter as `file-pruning/pushdown-file-pruning` evaluates a Hive partition predicate". That feature specifies Iceberg pruning. The Hive partition predicate under declared types (decimal `FILE_SIZE`, timestamp `LAST_MODIFIED`, exact `LIKE`) is owned by `file-pruning/partition-predicate-declared-types` and `file-pruning/pruning-predicate-translation`.
- Fix: Replace the reference with `file-pruning/partition-predicate-declared-types`.

## Design Depth

No `ADR: yes` direction exists, so `[ADR_OVERPROMOTION]` does not apply. Checked against ADRs `partition-columns-via-datafusion-native-mechanism`, `pruning-paths-share-one-parsed-filter`, `catalog-table-neutral-format-tag-opaque-vending-key`, and `declared-output-column-single-authority-emit-type`: no `[ADR_CONFLICT]`. The architecture delta has the correct BASE hash, copies each changed section whole, and matches plan.md's components and data flows: no `[ARCHITECTURE_DRIFT]` beyond the type-mapping gap raised under Feasibility.

#### [DESIGN_VIOLATION] BLOCKER
- Location: intent.md § Directions [D3]; plan.md § Implementation Notes ("`ScanTuning` gains `file_chunk_size: Option<u64>`; present only for a file table")
- Issue: Information hiding. A chunk size is a property of one table, but `ScanTuning` is flattened into `CommonScanSpec` and applies to the whole scan. `JoinSpec`, the broadcast dimension leg, has its own `files`, `logical_schema`, `partition_columns`, and `storage`, but no tuning. In the planned join "with the Iceberg table on the file path", the scan cannot tell which leg is the file table. If the file table is the dimension, the field cannot be expressed. If it is the fact, the field also applies to the Iceberg leg. An `Option` that is "present only for a file table" is also a format flag in disguise, which the AGENTS.md rule "never on format identity" forbids.
- Fix: Put the chunk size on the leg it describes. For example, add it beside `partition_columns` in both `CommonScanSpec` and `JoinSpec`, or carry it in each `FileEntry`, so each leg's scan source follows from its own content. Update D3, the implementation note, and the architecture delta's datafusion-scan line. Add a join test in which the file table is the dimension and one in which it is the fact.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: intent.md § Directions [D2]; plan.md § Implementation Notes ("records each file's path, size, last-modified instant, ETag, and media type as partition values")
- Issue: D2 names four attributes, and the implementation note adds the ETag as a fifth partition value. `FileEntry::partition_values` gives a key that `partition_columns` does not list a defined meaning: "a per-file value (an Iceberg `identity` partition field) that wins over the data file". An ETag in that map reuses a field with a different meaning, and `FILE_PATH` repeats `FileEntry.path` in every entry, which enlarges each shard's `files` cell (`VARCHAR(2000000)`).
- Fix: Add a direction that names the ETag's carrier in the scan spec and explains why it does not conflict with the identity-partition meaning, or carry the ETag in a neutral field of `FileEntry` (for example a widened version field). State whether `FILE_PATH` is filled from `FileEntry.path` instead of a duplicated partition value.
