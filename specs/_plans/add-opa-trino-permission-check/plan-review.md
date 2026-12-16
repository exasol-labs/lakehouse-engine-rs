# Plan Review Findings: add-opa-trino-permission-check

## Summary
- Axes checked: 4/4
- Total findings: 11 (Blockers: 1, Findings: 10)
- Intent Fidelity blockers: 0

## Intent Fidelity

No objection on drift, creep, or reduction. Axis checked: every scope item of #750 maps to a scenario or a docs row, all four interview answers are carried out as given, and nothing from the issue's "Out of scope" list is built. One gap follows.

#### [INTENT_GAP] FINDINGS
- Location: plan.md § Impact "Limits to document"; intent.md § Directions D4
- Issue: The adapter always sends `"groups": []`. A policy rule that denies by group membership (`"x" in input.context.identity.groups`) is therefore never true, so the engine allows a table that Trino refuses under the same policy. #750 puts groups out of scope but asks to "enforce those same policies without any rewrite", and plan.md § Summary says deployments "keep their policies unchanged". D4 records the empty list but not this effect, and the limits list omits it.
- Fix: In plan.md § Impact, add the limit "Group rules do not apply: the adapter sends no groups, so an allow rule by group refuses and a deny rule by group is skipped", and have the `docs/security.md` section state it. Extend D4 with the same consequence.

## Feasibility

No objection on the enforcement point, request path, or shared client. Axis checked: `TableScanResolver::for_request`, both of its callers (which already hold `InvolvedColumns`), `StatementCatalog::unchecked` and `admit`, `authed_post_json`, `PermissionSettings`, and `read_catalog_connection`, which runs before role assumption.

#### [NFR_IGNORED] FINDINGS
- Location: vs-adapter/opa-permission-check/spec.md § Background (`opa_trino_catalog` default); plan.md § Impact "Limits to document"; intent.md D5
- Issue: The default "defaults to the CONNECTION's `warehouse`" can turn the check into an allow-all. The Lakekeeper bridge has a setting, `TRINO_ALLOW_UNMANAGED_CATALOGS=true`, that allows every operation on a catalog name it does not manage. Evaluated on this checkout's OPA with that setting overridden to true, `data.trino.allow` answered `true` to both `AccessCatalog` and `SelectFromColumns` for an unknown user and the catalog name `not_the_trino_name`. With the setting off, the same table request answered `false`. An operator with that setting whose Trino catalog name differs from the warehouse name, and who omits or mistypes `opa_trino_catalog`, gets no refusal and no error.
- Fix: In plan.md § Impact, add the limit "A wrong Trino catalog name can allow every table when the bridge runs with `TRINO_ALLOW_UNMANAGED_CATALOGS=true`", with the instruction to set `opa_trino_catalog` to the name in the bridge's `trino_catalog` and to confirm one denied table after setup. Have `docs/security.md` and the `opa_trino_catalog` row of `docs/catalogs.md` carry it, and record it in D5.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: plan.md § Context (the two "Trino 476" bullets); § Scenario Coverage row `the_input_equals_the_one_trino_sends_for_reading_a_table`
- Issue: Compatibility rests on the exact request Trino sends, but the plan's evidence is Trino class names, not an observed request. The "Observed" table covers OPA and Lakekeeper only. The unit test would compare the adapter's JSON with a hand-written value, so it cannot detect a wrong reading of Trino. The Lakekeeper counterpart compares with a recorded exchange (`the_request_equals_the_one_recorded_from_lakekeeper`). The test name also overstates the result, because D4 leaves out `softwareStack`, which the vendored bridge reads (`trino/check.rego`, `_trino_reads_metadata_tables_before_views`).
- Fix: Capture the `AccessCatalog` and `SelectFromColumns` bodies once from a real Trino 476 over a mixed-case table, commit them as a fixture, and have the unit test compare against the fixture minus the fields D4 names. If no capture is made, add a direction stating that the input shape is taken from Trino's source and was not observed, and rename the test.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: vs-adapter/opa-permission-check/spec.md § "The adapter sends Trino's authorization input for reading a table"
- Issue: The plan does not say what happens to a source table whose name has the form `<table>$<type>`. The bridge reads such a name as a Trino metadata table and decides it on the base table. On this checkout's OPA, the analyst, who may read `opa.allowed` and not `opa.denied`, got `true` for `allowed$history` and `allowed$files`, and `false` for `denied$history`. For `history`, `refs`, `properties`, and `metadata_log_entries`, the bridge asks only for `get_metadata` on the base table (`trino/allow_table.rego`). If a catalog holds a real table with such a name, OPA would answer about a different table than the one the engine reads. This review did not test whether Lakekeeper accepts such a name.
- Fix: Test whether Lakekeeper creates a table named `t$history`. If it does, add a step to this scenario that refuses a table whose name contains `$` or `@` without asking OPA, with a unit test. If it does not, add a direction that records the observed refusal.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Implementation Design
- Issue: The tests need `opa.Denied_Mixed` with the column `Secret`, a granted user whom the policy denies the catalog, and a CONNECTION client without `manage_grants`. The design lists the policy and the proxy host but none of the harness changes. `opa_fixture.rs` seeds one lower-case schema for every table in `OPA_TABLES`. `lakekeeper_authz.rs` reconciles only the scopes in `ALL_SCOPES` and sets the grants. `CatalogConnectionPassword::with_permission_check` in `common/stack.rs` hardcodes `LAKEKEEPER`.
- Fix: Add an Implementation Design bullet that names `opa_fixture.rs` (the mixed-case table and the OPA virtual schemas), `lakekeeper_authz.rs` (`ALL_SCOPES` and the grants of the new users), and `stack.rs` (an `OPA_TRINO` payload helper), with each new user and its grants.

## Requirement Quality

No objection on requirement conflicts. Axis checked: `speq plan validate` passes, and the deltas were compared with the recorded `lakekeeper-permission-check`, `connection-credentials`, `catalog-http-resilience`, `export-catalog-storage`, `pushdown-format-neutral-resolution`, `pushdown-catalog-session`, and `forward-proxy` specs. The facts dropped from the Lakekeeper Background remain in that spec's scenarios.

#### [COMPLETENESS_GAP] BLOCKER
- Location: plan.md § Scenario Coverage
- Issue: `specs/testing.md` § Testing strategy requires: "Access control is proved end to end: an allowed user, a denied user, a query over several tables where only some are granted, a view, and a revoked grant." No row for the OPA mode queries through a view. The row for `the_opa_policy_decides_each_fixture_tables_query` also does not mention the revoked grant that its scenario's last step requires. The Lakekeeper mode has both (`permission_check_sees_the_user_who_queries_a_view_not_its_owner`, `permission_check_refuses_the_same_query_once_a_grant_is_revoked`).
- Fix: Add a coverage row for an E2E test in `e2e_lakekeeper/opa.rs` where a user without a grant queries a granted owner's view over an `OPA_TRINO` virtual schema and is refused under their own mapped Trino user. Add a matching step to "The OPA policy decides a live Exasol user's query". State in that scenario's existing row that the test revokes the grant on the second table and repeats the query.

#### [COMPLETENESS_GAP] FINDINGS
- Location: vs-adapter/opa-permission-check/spec.md § "OPA fields without OPA_TRINO have no effect"; plan.md § Scenario Coverage
- Issue: Two parts are open. (1) The scenario covers only "string values". The plan reads both fields with `policy_field`, which refuses a non-string value whatever `permission_check` holds, while the interview answer is "Ignore them". No step says which applies. (2) The one test uses an absent `permission_check` and an unreachable address. It covers neither the `LAKEKEEPER` case nor "SHALL NOT validate the address", because an unreachable address can still be a valid one.
- Fix: Add a step stating that a non-string `opa_policy_uri` or `opa_trino_catalog` is refused while the check is off, as `user_mapping` is. In the coverage row, use a malformed address such as `not a url`, and add a case or unit row with `permission_check` set to `LAKEKEEPER`.

#### [COMPLETENESS_GAP] FINDINGS
- Location: vs-adapter/opa-permission-check/spec.md § "Unusable OPA fields are rejected before any request"; intent.md D6
- Issue: D6 refuses user information "because errors show it", but a query string is shown in the same errors and can also hold a secret, such as a gateway key. "An OPA request without a boolean decision refuses the query" redacts only the listed CONNECTION fields and the bearer token. The spec does not say whether a query string or a fragment is accepted. The Lakekeeper mode refuses both (`lakekeeper_management_url`).
- Fix: Add "or one that holds a query string or a fragment" to the `opa_policy_uri` defects in the GIVEN step, extend D6, and add both to the defect rows of the test. State that the error for a refused address does not repeat its user information or query string.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Checklist; § Scenario Coverage row for "Every pushdown request shape plans each table from its file list and its column notes"
- Issue: The checklist misses tests that this change affects. (1) `cargo test --workspace --lib` skips the host tests in each crate's `tests/it`, which include the public-surface and crate-boundary tests of `lakehouse-catalog`, a crate that gains public functions. CI runs `cargo test --workspace`. (2) The Lakekeeper filter `opa permission_check a_statement_sends_one_token` skips `a_union_statement_checks_every_table_its_pushdowns_read` and `lakekeeper_oauth_batch_check_and_vended_reads_go_through_the_proxy`, which run through the rewritten `PermissionSettings` and `for_request`. (3) The pushdown-shape scenario is mapped to a Unity test that no step runs, and the changed clause, the refusal under other catalog kinds, is proved by the `direct_storage.rs` row instead.
- Fix: Change the host step to `cargo test --workspace`. Add `a_union_statement` and `lakekeeper_oauth_batch_check` to the Lakekeeper filter. Map the pushdown-shape scenario's changed clause to `malformed_connections_are_rejected_at_create_virtual_schema`, and either add a step that runs the one Unity test or state that it is not run.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Implementation Design, Docs table, rows `docs/catalogs.md` and `specs/mission.md`
- Issue: The `docs/catalogs.md` row covers only the field table. Three other passages of that file name only Lakekeeper: the Lakekeeper recipe's pointer to the check, the note that a `LAKEKEEPER` check does not hide comments, and § "Catalog request timeouts and retries", which lists the servers the limits apply to. In `specs/mission.md`, the opening paragraph of Core Capability 8 has the same server list, and the plan updates only "Access control".
- Fix: Extend both rows to name these passages.

## Design Depth

No objection. Axis checked:
- **Modules:** `opa.rs` hides the JSON, the operation names, and the letter-case rule behind two functions. One enabled `PermissionSettings` variant with a policy source keeps the mode choice in `permission.rs`. The dependency direction between `lakehouse-catalog` and the engine is unchanged.
- **ADRs:** intent.md promotes no direction to an ADR. The plan conforms to `permission-check-runs-where-a-pushdown-first-reads-table-metadata`.
- **Architecture delta:** BASE equals `git hash-object specs/architecture.md`, and the three CHANGED blocks differ from the current sections only in the CONNECTION fields, the HTTP client's server list, and the OPA dependency.
