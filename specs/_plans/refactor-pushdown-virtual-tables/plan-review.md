# Plan Review Findings: refactor-pushdown-virtual-tables

## Summary
- Axes checked: 4/4
- Total findings: 8 (Blockers: 0, Findings: 8)
- Intent Fidelity blockers: 0

## Intent Fidelity

No objection, axis checked. Evidence: each acceptance criterion of #771 (one parse per note, no identifier-plus-columns pair, no name matching in `ColumnTypes::of`, byte-identical golden SQL, unchanged error texts, the permission, join, and column-note E2E tests) maps to a plan section. The four interview answers are carried out as given: the model is built in `AdapterRequest::parse`, the new error order is recorded as a direction only (D2), `distinct_counts` and `ResolvedJoinSide` are in scope, and the types live in `adapter/virtual_table.rs`. Out-of-scope items (note format, `ScanSpec` wire format, pushdown behavior) are untouched. One call site needed for criterion 2 is missing from the call-site table. It is filed under Requirement Quality.

## Feasibility

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Design › Call sites (`JoinLeaf`, `ResolvedJoinSide` rows) and § Test fixtures
- Issue: "`table: &'r VirtualTable`; `DetectedJoin` and `JoinShape` take the lifetime". The test helpers that return these types from a `&Json` own no `AdapterRequest` that the borrow could point into: `join_shape` and `detected_join` in `pushdown/test_support_tests.rs` (`detected_join(` has 49 test call sites), `request_typed` (23), `request_sides` (14), `resolved_side` and `customer_orders_sides` in `joins/joins_tests.rs`, `resolved_customer_side` and `resolved_orders_side` in `dispatch_golden_tests.rs`, and the `leaf()` helpers in `statistics_tests.rs`, `condition_filters_tests.rs`, and `attribution_tests.rs`. Today each one parses the request inside the helper and returns an owned value, so none of them compiles once the type holds a borrow. The plan says only that "a test helper builds a `VirtualTable`" and never says who owns the value.
- Fix: In plan.md § Test fixtures, state how the helpers get a `VirtualTable` that outlives the value they return. Options: they take a caller-owned `&AdapterRequest` or `&VirtualTable`; the support module leaks or caches one; or the production type holds `Arc<VirtualTable>`. Name the helpers above and the one choice they all use.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Test fixtures; intent.md § Directions D6
- Issue: The type-map test helpers pass `ColumnTypes::of` separate type and declared-field lists, which is the name matching the plan removes: `column_types` (about 139 call sites), `declared_column_types`, `column_types_under`, `refusing_column_types`, `involved_of`, `first_table_column_types`, and `request_typed` in `pushdown/test_support_tests.rs`. The plan does not say how they build a `VirtualTable`. The choice changes test outcomes. For example, `binary_detection_resolves_a_shared_column_name_per_leg` (`joins/sql_builders_tests.rs`) declares the binary column only in `side.scan.logical_schema`. If `request_typed` reads the side's `VirtualTable`, whose request columns carry the new non-binary default note, the expected `_LH_BYTES_PAYLOAD` filter disappears. Two unit tests of `ColumnTypes::of` are also left out:
  - `the_column_type_map_takes_the_first_declared_field_of_a_case_folded_name` (`pushdown/support_tests.rs`) pins the removed by-name rule. A model where each column holds its own declaration cannot express that input.
  - `the_column_type_map_takes_each_binary_layout_from_the_declared_field` has a column (`N`) that no field declares.

  The switch from name matching to each column's own declaration preserves results only if every Exasol column name is the uppercase fold of its declared source name and no two columns fold to the same name. The column-source-notes Background states the fold. The plan states neither premise.
- Fix: In plan.md § Test fixtures, say how each listed helper builds its `VirtualTable`, for example a default declaration per column with the given fields attached by upper-cased name inside the helper. Say that tests which declare binary or refused columns on a side keep their assertions. Under § Dead Code Removal, list `the_column_type_map_takes_the_first_declared_field_of_a_case_folded_name` as deleted, because the change makes its assertion false (`specs/testing.md` § Regression guards). In intent.md, add a direction stating the equivalence premise and citing the column-source-notes Background.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: plan.md § Impact ("None for query results"); intent.md § Directions D2
- Issue: `VirtualTable::read` reads the column notes of every entry in `involvedTables`. Today, under `LAKEKEEPER` or with no check, only the tables a plan resolves get their column notes parsed. The permission ADR's own consequence says "A table that the request involves is checked even if no plan reads it". If an involved table that no plan reads carries an unreadable column note, or has every column refused, a query that succeeds today would now fail. "None for query results" depends on the premise that every involved table of a pushdown request is one the plan resolves. The plan neither states nor proves it.
- Fix: Add a direction to intent.md stating that premise. Prove it live: run a request shape whose `involvedTables` lists more than its FROM tables, or show that Exasol sends none, through `EXPLAIN VIRTUAL` on the local stack. Alternatively, narrow § Impact to the shapes proven.

#### [NFR_IGNORED] FINDINGS
- Location: plan.md § Impact ("Each error names only the virtual table and its columns"); intent.md § Directions D4 ("their text holds table and column names and a JSON parse location")
- Issue: Both statements are wider than the error texts in `column_notes.rs`:
  - The all-refused error and the refused-partition error also carry the recorded refusal reasons, which hold source type names and nested member paths.
  - The unreadable-note error appends serde_json's message, which quotes the offending value (for example `invalid type: string "..."`), not only a location.

  Under `LAKEKEEPER` these texts now reach a user the check would deny. Under `OPA_TRINO`, `source_columns` already runs `declared_schema` before the check. `docs/security.md` § "What the check does not enforce" covers table names, column names, and column types only. The project's proven-claims rule also requires a live check before the plan states what every reader of the virtual schema can see.
- Fix: Correct D4 and § Impact to list what the texts actually carry. Then pick one:
  - (a) Prove live that a user with only the reader grants can read `SYS.EXA_ALL_VIRTUAL_COLUMNS.ADAPTER_NOTES`, which holds the same reasons, and cite that result.
  - (b) Move `AdapterRequest::parse` inside the `redact_error` block of `handle_pushdown_request`, which leaves D4 with nothing to accept. This does not address the disclosure question, so (a) or a narrowed § Impact is still needed.

## Requirement Quality

No spec deltas, so the ambiguity, conflict, and Background checks apply only to D1's claim that no recorded scenario becomes false. The following scenarios stay true, checked with `speq` and the spec text:
- `pushdown/pushdown-planning-request-validation` "A column the request does not declare fails the request" ("before any catalog request other than the permission check's"). The undeclared-column check stays in planning, after `admit`.
- `vs-adapter/column-source-notes` (all scenarios).
- `pushdown-joins/pushdown-planning-join-fallback` (hard error only on a missing identifier note).
- `file-planning/pushdown-planning-file-resolution`.
- `access-control/lakekeeper-permission-check` "refused before any request" (`check_for` runs before the parse).

`speq plan validate` passes.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Design › Call sites
- Issue: The table omits `resolve_one_join_side(table_name, table_identifier, resolver, filter, involved, statistics_columns)` in `joins/planning.rs`. It takes a table's name, identifier, and columns as separate arguments, which acceptance criterion 2 forbids. The table also omits the readers of `JoinLeaf::table_name` that must switch to `table.name`: `JoinLegs::from_leaves` (`joins/attribution.rs`), `joins/statistics.rs`, and `joins/mod.rs` (the `involved_table` map and the `resolve_one_join_side` call).
- Fix: Add a call-site row: `resolve_one_join_side` takes `&VirtualTable` in place of name, identifier, and `InvolvedColumns`. Add one row for the `JoinLeaf::table_name` readers.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Verification › Scenario Coverage
- Issue: The table lists no identifier-note scenario, although their unit tests change call site or failure point:
  - `pushdown_without_an_identifier_note_fails_naming_refresh` and `pushdown_known_involved_table_resolves_identifier` (`adapter_tests.rs`) call the removed `resolve_pushdown_identifier`. They are tagged `/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table` (`file-planning/pushdown-planning-file-resolution`).
  - `a_leg_without_an_identifier_note_is_err` and `each_leg_reads_its_identifier_from_its_own_involved_table` (`joins/planning_tests.rs`) are tagged `Each join leg resolves its catalog identifier from its own identifier note`. The first now fails inside `adapter_request`, which panics on a parse error, and no longer in `detect_join`.
  - `table_identity_tests.rs` builds requests with deliberately unreadable notes through `AdapterRequest::parse`.
- Fix: Add rows for both scenarios. Name each test, the function it calls after the change (`AdapterRequest::parse`, or `read_identifier(&InvolvedTable)`), and confirm that its assertions stay unchanged.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Verification › Checklist (E2E rows)
- Issue: The change replaces how the binary layout and refusal of each column are derived (`ColumnTypes::of`) and where the declared schema, field ids included, is built. No E2E test of either is selected. The `direct_storage::` filters are enumerated, so they exclude the binary tests in that module.
- Fix: Add these tests to the E2E rows:
  - Local suite: `scan::iceberg_binary_columns_read_and_filter_as_lowercase_hex`, `scan::a_hex_literal_on_a_binary_partition_column_prunes_files_at_plan_time`, `scan::a_join_compares_a_binary_filter_on_the_raw_bytes_on_both_join_paths`, `scan::e2e_renamed_column_resolves_by_field_id`, `direct_storage::direct_storage_binary_columns_read_and_filter_as_lowercase_hex`, `direct_storage::binary_as_string_reads_variable_length_binary_columns_as_text`, `refresh::filter_on_rename_swapped_iceberg_columns_prunes_by_declared_field_id`.
  - Unity suite: `unity_unusable_column_mapping_metadata_refuses_only_its_column`.

## Design Depth

ADR checks: intent.md has no `ADR: yes` direction, so no over-promotion. No ADR conflict. `permission-check-runs-on-the-parsed-request-before-planning` still holds: its consequence "a user who may not read a table gets the refusal before an error of planning, such as an undeclared column" stays true because `ensure_columns_declared` runs in `handle_pushdown`, after `admit`. `pushdown-table-loads-once-prunes-per-reference` holds because the declared schema is still derived per reference. Architecture delta checks:
- The BASE matches `git hash-object specs/architecture.md` (`cb3b3367…`).
- The Components CHANGED block is a full copy of the section with three edits: the vs-adapter and pushdown-planner lines, and a new virtual-table line.
- Data Flow (prune against the declared schema the column notes carry), Constraints (declared schema read from column notes at pushdown; only vs-expression reads the request JSON), and Interfaces stay true, so no other block is needed. No architecture drift.

#### [DESIGN_VIOLATION] FINDINGS
- Location: plan.md § Design › The model (`VirtualTable::declared_schema`), § Module ownership, § Dead Code Removal (Tests row)
- Issue: Information hiding. Two facts belong to the column note format, which column-notes owns: a note's `partition` is a position among the ordered partition columns, and a `refused` note goes to the refused list, not the logical schema. The plan moves both rules into `VirtualTable::declared_schema`, while `DeclaredSchema` and `ensure_scannable` stay in `column_notes`. That contradicts "`virtual_table` composes the two and owns no format", and a change to the meaning of the note would need edits in two modules. The Tests row then moves `partition_columns_are_ordered_by_their_recorded_position_not_by_column_order`, `a_table_is_refused_as_a_whole_only_when_every_column_is_refused`, and `a_refused_partition_column_fails_the_parse_naming_the_column_and_its_reason` away from `ensure_scannable`. `specs/testing.md` § Regression guards says "Tests of the code left behind stay with that code".
- Fix: In § Module ownership, give `column_notes` one constructor, `DeclaredSchema::of(table, declarations)`, that splits readable from refused fields, orders the partition columns by position, and runs `ensure_scannable`. `VirtualTable::read` and `VirtualTable::declared_schema` call it. Keep the three tests above in `column_notes_tests.rs`, with only call-site edits. Move only `missing_or_unreadable_note_names_table_column_and_refresh` if its subject, `ColumnDeclaration::read`, needs `virtual_table`. Otherwise keep it too, and update the Scenario Coverage row.
