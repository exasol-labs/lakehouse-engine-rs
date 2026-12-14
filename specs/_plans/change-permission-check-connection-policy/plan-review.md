# Plan Review Findings: change-permission-check-connection-policy

## Summary
- Axes checked: 4/4
- Total findings: 10 (Blockers: 1, Findings: 9)
- Intent Fidelity blockers: 0

## Intent Fidelity
No objection, axis checked. Every scope item of #747 maps to plan content: fields added (`vs-adapter/lakekeeper-permission-check` Background), properties removed (`property-name-validation` 21-name list, Dead Code Removal), unknown fields refused under every kind with one error (`connection-credentials` NEW scenarios), validation on CREATE, REFRESH, SET, and pushdown ("Invalid permission fields are rejected before the catalog is contacted"), docs `security.md`, `tuning.md`, and `catalogs.md` with the escaped multi-line example (Implementation Design § Docs), the moved E2E tests and the two new E2E tests (Scenario Coverage), and the three trade-offs (Impact). The export refusal, the scan UDF exemption, and the generic unknown-property error for stored properties follow the `## Interview` answers. The issue's out-of-scope list is honored.

## Feasibility

#### [NFR_IGNORED] FINDINGS
- Location: plan.md § Impact, first bullet
- Issue: "A virtual schema that still stores them runs its queries unchecked until an operator moves the policy into the CONNECTION payload." The upgrade fails open, which the interview accepted. The only planned notice is "The PR description must state this migration". The AGENTS.md no-trace rule keeps it out of `docs/`, so an operator who upgrades from a release reads no notice unless the release notes carry it.
- Fix: In plan.md § Impact, name where the release notes of the version that ships this change get the migration text (the `ALTER VIRTUAL SCHEMA ... SET ... = null` unset and the move into the CONNECTION payload), and add that step to § Checklist.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: intent.md § Directions; plan.md § Implementation Design
- Issue: The plan assumes that an Exasol CONNECTION password holds a `user_mapping` template as large as a virtual-schema property value held. `adapter/permission.rs` sizes its render fuel for "a 5,000-entry lookup table". No direction states the maximum `IDENTIFIED BY` length, and no step verifies it.
- Fix: Measure the maximum `IDENTIFIED BY` length on the Docker Exasol with `exapump sql`, add a direction that states it, and, if a lookup-table template of the planned size does not fit, state the limit in the `docs/security.md` section that the plan rewrites.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Dead Code Removal
- Issue: The table names only `permission_setup` in `e2e_lakekeeper_test.rs`. These sites also set or name the removed properties: `create_proxy_virtual_schema` (`.with_property("PERMISSION_CHECK"/"USER_MAPPING")`, line 1628), which the catalog-session test runs on. `uninspecting_password()` builds the payload swapped into `CONN_UNINSPECTING` after the create, so without the policy `VS_UNINSPECTING` runs with the check off. Also `tests/common/lakekeeper_authz.rs` (comments, lines 2 and 29), `crates/lakehouse-catalog/tests/fixtures/lakekeeper/batch-check/README.md` (line 84), the `USER_MAPPING` import in `adapter/permission_tests.rs`, and the sample denial error in `docs/security.md` (line 179, "mapped by 'USER_MAPPING'"). The § Checklist grep catches the names, but not the missing policy in the `uninspecting_password()` payload.
- Fix: Add rows to § Dead Code Removal for each site above, and state that `uninspecting_password()` and the proxied CONNECTION payload carry `permission_check` and `user_mapping`.

## Requirement Quality

#### [REQUIREMENT_CONFLICT] FINDINGS
- Location: vs-adapter/lakekeeper-permission-check/spec.md § Background bullet 1; Scenario "A CONNECTION without permission_check leaves every request unchanged and contacts no management API"; Scenario "Invalid permission fields are rejected before the catalog is contacted"
- Issue: The Background says "With the check off, `user_mapping` is ignored", and the off scenario says "with or without `user_mapping`". The invalid-fields GIVEN refuses a payload that "sets `permission_check` or `user_mapping` to a JSON value that is not a string", with no condition on the check being on (D1). A payload with no `permission_check` and `"user_mapping": 1` is refused under one scenario and accepted under the other.
- Fix: In the Background, write "With the check off, a string `user_mapping` is ignored, and a non-string one is refused". In the off scenario's GIVEN, write "with or without a string `user_mapping`".

#### [COMPLETENESS_GAP] FINDINGS
- Location: export/export-catalog-storage/spec.md § Scenario "A CONNECTION that sets permission_check is refused before any data is read"; intent.md D2
- Issue: The scenario and D2 refuse "a non-empty `permission_check`". That term covers only strings. `"permission_check": true`, `0`, `null`, or `{}` is undefined for the export, while the adapter refuses each of them (D1). Accepting them silently drops policy, which #747 reason 3 forbids.
- Fix: In the GIVEN, write "a CONNECTION whose payload sets `permission_check` to any value other than the empty string", and add to D2 that the export refuses a non-string `permission_check`.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: vs-adapter/lakekeeper-permission-check/spec.md § Scenario "A user who can alter the virtual schema but not its CONNECTION cannot switch the check off"
- Issue: The WHEN lets the user run "`ALTER VIRTUAL SCHEMA ... SET` with any property other than `CATALOG_CONNECTION`", and the THEN requires the denial after each statement. `vs-properties/table-filter` removes an excluded table from the virtual schema, so after `SET TABLE_EXCLUDE` naming the table, or `SET NAMESPACE` to another namespace, the query fails for a missing object, not with the denial. The THEN is false for those properties, and "any property" has no finite test.
- Fix: Replace "with any property other than `CATALOG_CONNECTION`" with a named tuning property, such as `SET PARALLELISM_FACTOR = '2'`, plus the REFRESH. Do not name a removed property, because the AGENTS.md no-trace rule applies to specs and tests.

#### [COMPLETENESS_GAP] BLOCKER
- Location: plan.md § Scenario Coverage, row "A user that user_mapping cannot map is refused before any request"
- Issue: The row proves the scenario with `an_unmappable_user_is_refused_before_role_assumption_or_any_catalog_request` in `adapter_tests.rs`, where "fake STS and catalog servers record no request". AGENTS.md says "fake servers only for fault injection", and `specs/testing.md` § Testing strategy says "A coverage gap is closed by a unit test of pure logic, never by a multi-module host test or a fake", and a unit test "asserts nothing on a fake's request log". Recording that no request arrived is not fault injection.
- Fix: Replace the row with an E2E test. It queries as an unmappable user, such as the delimited user `ALICE SMITH` under `oidc~{{ user }}@corp.net`, through a CONNECTION whose payload sets the policy, `aws_assume_role_arn`, and an `aws_sts_endpoint` on a closed local port (with `ALLOW_HTTP`). It asserts that the error is the mapping refusal and not an STS error. Keep the pure unit test `a_user_without_a_valid_principal_is_refused` for the mapping logic.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Scenario Coverage, rows "A CONNECTION without permission_check leaves every request unchanged and contacts no management API" and "The check is accepted only for an Iceberg REST catalog URI that ends in /catalog"
- Issue: Both rows are unit tests only. Both scenarios state I/O outcomes ("MUST NOT send any request to the Lakekeeper management API", "SHALL list the namespace as it does with the check off"). `specs/testing.md` § Coverage rule requires an E2E test for any scenario that is not pure computation and not fault injection.
- Fix: Add E2E coverage in `e2e_local/connection_validation.rs`. Create and query a virtual schema through a CONNECTION with no `permission_check` and a `user_mapping` that does not compile. Assert the kind error under a non-Iceberg REST `CATALOG_KIND`, and the URI error for an Iceberg REST catalog URI that does not end in `/catalog`. Tag each test with its `/// Scenario:` line.

#### [BACKGROUND_DRIFT] FINDINGS
- Location: vs-adapter/lakekeeper-permission-check/spec.md § Background bullet 2
- Issue: "The adapter reads the policy with the CONNECTION, on every createVirtualSchema, refresh, and setProperties request and once per statement for its pushdowns, so an `ALTER CONNECTION` applies from the next statement." This is behavior (D3) and trade-off 2 of Impact, and no scenario step depends on it.
- Fix: Move it into a step of "Invalid permission fields are rejected before the catalog is contacted": an `ALTER CONNECTION` that breaks the policy of a working virtual schema refuses the next statement's query. Then drop the bullet.

## Design Depth

#### [DESIGN_VIOLATION] FINDINGS
- Location: plan.md § Implementation Design, first bullet; § Scenario Coverage row `every_field_a_reader_reads_is_known`
- Issue: Information hiding. The set of payload field names becomes one decision held in three places: the closed list in `connection.rs`, the key literals in `parse_creds`, and the nine keys of `StorageCreds::from_json` in `lakehouse-catalog`, plus Glue's `use_sigv4` read in `adapter/connection.rs`. A listed name that no reader reads is dropped silently, the failure #747 removes. The plan does not say how the unit test sees the readers without reading source files, which `specs/testing.md` forbids.
- Fix: In § Implementation Design, state that `every_field_a_reader_reads_is_known` sets every listed name to a non-default value, then asserts that the name check passes and that `parse_creds` plus the policy value populate every `ConnectionCreds` field and both policy fields. A listed name that no reader reads then fails the test.

No ADR objection, axis checked. intent.md has no `ADR: yes` direction. The plan conforms to the accepted ADRs `permission-check-runs-where-a-pushdown-first-reads-table-metadata`, the statement-state ADR in `049-change-pushdown-table-loading-statement-cache.md`, `catalog-auth-credentials-live-on-connectioncreds-never-on-the-udf-boundary-payload` (D6 keeps policy off `ConnectionCreds`), and `unity-catalog-auth-reuses-connection-fields`.

No architecture-drift objection, axis checked. `architecture.md` BASE `75769736` equals the hash of `specs/architecture.md`. Each DELTA:CHANGED section matches the current section except for the intended lines: the CONNECTION interface and the Lakekeeper dependency. § Constraints already names "the resolved CONNECTION" in the statement state, which now carries the policy.
