# Plan Review Findings: add-export-lakekeeper-permission-check

## Summary
- Axes checked: 4/4
- Total findings: 12 (Blockers: 0, Findings: 12)
- Intent Fidelity blockers: 0

## Intent Fidelity

No drift, creep, or reduction: axis checked. Each scope bullet of #754 maps to a scenario (mapping and check before any row, refusal that names user, target, and action, shared field validation, direct writer call, warehouse `manage_grants` docs). The four interview answers are carried out as given. Import stays out of scope.

#### [INTENT_GAP] FINDINGS
- Location: `intent.md` § Directions D4 and D5; `access-control/export-permission-check/spec.md` § "A right revoked after the statement started refuses the writers"
- Issue: #754 says "A refused export writes nothing". That holds for a refusal in the statement's first call, not for a refusal in a writer. Writers open the table at different times and each commits on its own (ADR `export-has-no-final-commit-per-writer-commits`: "A failed parallel export can leave the commits of some writers in the table"). A revocation or a password change between two writers fails the statement and leaves the rows of the writers that passed. The namespace that the first call created also stays. D4 and D5 state neither effect.
- Fix: Add a direction to `intent.md` that says a refusal in a writer can leave the created namespace and the commits of writers that already passed, and that `SINGLE_COMMIT = 'true'` avoids partial rows. Add the same statement to the `docs/security.md` item of the Documentation row in `plan.md` § Requirements.

## Feasibility

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: `plan.md` § Verification, tests `export_refuses_when_the_connection_cannot_inspect_the_target` and `export_needs_grant_inspection_only_on_the_target_namespace`
- Issue: Both tests need a CONNECTION identity that holds `manage_grants` and `create` on one namespace and nothing on the warehouse. No existing test principal fits. `lakehouse-reader-b` must manage no grant, because the OPA tests and the existing `CannotInspectPermissions` test depend on that (`specs/testing.md` § Fixtures). `lakehouse-checker` has its grants replaced by two `authz_` tests. The plan mentions only "a grant on a namespace or table created at run time". A new client is an entry in the Keycloak realm file, which Keycloak imports when its container starts, so a running stack must be recreated.
- Fix: In `plan.md` § Verification, name the CONNECTION identity these two tests use. If it is a new Keycloak client, list the realm file `scripts/keycloak-realm-iceberg.json` and the harness's principal list as changes, and add the stack recreation to the Checklist.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: `intent.md` § Directions D1; `plan.md` § Requirements, row Signature
- Issue: D1 rests on "only the engine's scripts can read it". `docs/security.md` § Owner grants says otherwise: with a per-schema or unscoped `ACCESS` grant, any script the grantee runs in that scope can read the CONNECTION's secret, and so can sign any spec. The plan also signs under any password. The engine derives its other password key only when the password carries secret material, and the `LAKEKEEPER` policy does not require a catalog credential. A password without a secret gives a key that anyone who knows the warehouse and the template can derive.
- Fix: Extend D1 with both preconditions: the exporting user holds only the script-scoped `ACCESS` grant, and the password holds a secret. State in the Signature row what the export does with the check on and no secret in the password (refuse it, or accept it with the reason). Add the script-scoped precondition to the "Who can bypass the export script" item of the Documentation row.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: `plan.md` § Context and § Requirements, rows "Writer's question" and Signature
- Issue: The check and the signature both need the exporting user's name inside the writer, a SET script that runs in the SELECT the export generates. The SDK documents the current user as absent when the database does not report it. Today the export uses that name only in an error text, with a placeholder when it is absent. The plan does not say that the first call and the writers see the same name.
- Fix: Add a direction to `intent.md` that states the first call and every writer read the same current user, and cite the live observation that shows it. If it was not observed, make it the first step of the implementation.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: `plan.md` § Verification, Checklist row "Affected local E2E"
- Issue: The change touches the CONNECTION reader, the writer spec, and the catalog lookups of every export. The filter `export::` does not match the modules `export_append` and `export_partition`, so the local suite runs neither the appends into tables of another engine nor the `PARTITION_BY` exports, whose fields the new signature covers.
- Fix: Add `E2E_TEST_ARGS='export_append::'` and `E2E_TEST_ARGS='export_partition::test_partition_by'` to that row, or state why those tests are not affected.

## Requirement Quality

#### [COMPLETENESS_GAP] FINDINGS
- Location: `access-control/export-permission-check/spec.md` § "A direct call of the writer cannot skip the check"
- Issue: The title is absolute, but D3 states an exception: a user can replay the signed writer spec of their own export. In create mode the writer asks only for `create_table` and joins the table whose `lakehouse.export-id` matches. A user without `commit` can therefore append any rows to a table their export created, without a time limit. That also contradicts "A table that an export creates gives the exporting user no right on it". Only the docs are planned to say so.
- Fix: Add a scenario, or an AND step in "A direct call of the writer cannot skip the check", that states what a replay by the same user does: the writer asks Lakekeeper again, and a create-mode spec can append to the table its own export created. Add its test to the Scenario Coverage table.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `access-control/export-permission-check/spec.md` § "An exporting user that user_mapping cannot map is refused before any request"
- Issue: The scenario covers only a mapping that renders an empty id. The adapter's counterpart also refuses a request that names no user, a template that fails to run, and an id with a whitespace or control character. An absent user is the case that must never fall back to an unchecked export.
- Fix: Extend the GIVEN with the absent or empty user, the failing template, and the invalid id, and the THEN with "or state that the request names none". Name a unit test for the absent user in `plan.md` § Supporting tests, because Exasol SQL cannot produce it.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `plan.md` § Verification, Scenario Coverage
- Issue: `specs/testing.md` § Testing strategy requires access control to be proved end to end with "an allowed user, a denied user, a query over several tables where only some are granted, a view, and a revoked grant". No planned test exports from a view that another user owns. That case proves that the check uses the user who runs the statement and not the view's owner.
- Fix: Add a case to `export_succeeds_with_exactly_the_right_its_target_needs` and to `export_without_the_right_writes_nothing_and_names_it` that exports from a view owned by a user with the opposite Lakekeeper rights.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `intent.md` § Directions D7; `plan.md` § Impact
- Issue: The docs will tell operators that `write` is enough for an append. The published v0.15.3 model agrees, but every scenario and test grants `modify`. No planned test observes an append with `write` alone.
- Fix: Add a case to `export_succeeds_with_exactly_the_right_its_target_needs` that appends with only the `write` grant on the table.

#### [COMPLETENESS_GAP] FINDINGS
- Location: `plan.md` § Dead Code Removal, row "Test cases"; § Verification, `export_and_virtual_schema_refuse_the_same_permission_fields`
- Issue: The last step of the removed scenario moves to the new spec: four policy fields without `permission_check`, or with an empty one, SHALL export. The existing assertion for it, on `EXPORT_E2E_OPA_URI_CREDS` in `export_refuses_unwritable_connections_and_column_names`, covers two of the four fields. The plan neither moves nor extends it, and describes the new test only as a comparison of errors.
- Fix: List the `EXPORT_E2E_OPA_URI_CREDS` row and its assertion in Dead Code Removal, and state that the new test exports through a CONNECTION that sets all four fields, once without `permission_check` and once with an empty one.

#### [REQUIREMENT_CONFLICT] FINDINGS
- Location: recorded specs `export/export-privileges` § Background and "A user who holds the export privileges exports rows"; `export/export-into-script` § "An empty source exports zero rows"
- Issue: The first says an exporting user needs three Exasol privileges and that the export then SHALL succeed. The second says an export of a query without rows SHALL succeed. Neither has a condition on the CONNECTION. With the check on, the new feature refuses both when the Lakekeeper right is missing. The plan changes neither spec.
- Fix: Add a delta for `export/export-privileges` whose Background says that through a CONNECTION with `permission_check = 'LAKEKEEPER'` the user also needs the right that `access-control/export-permission-check` states. Add the same pointer to the zero-row bullet in the Background of `export/export-into-script`. List both in `plan.md` § Features.

#### [BACKGROUND_DRIFT] FINDINGS
- Location: `access-control/export-permission-check/spec.md`, feature description
- Issue: "therefore serves both the virtual schema and the export, and no second CONNECTION without a policy is needed" compares with the earlier behavior. No scenario step depends on it, and the project rule for specs forbids narration.
- Fix: Delete that sentence. The first and last sentences of the description state the behavior.

## Design Depth

No objection: axis checked.
- One owner per decision: the shared policy reader removes the export's own reading of the policy fields, the Lakekeeper request stays in the catalog crate beside the existing batch check, and the export owns the writer spec and its signature.
- D1 is the one `ADR: yes` direction. It names criterion 3, a search result, and § Interfaces, which the delta changes. A search of `specs/_decision/` found no accepted ADR on keys derived from the CONNECTION password.
- No ADR conflict: `plan-visibility-execution-privilege-split` asks later per-user authorization to preserve both privilege gates, and the plan keeps them. `export-has-no-final-commit-per-writer-commits` holds, because each writer asks and commits on its own.
- Architecture delta: BASE equals the current hash of `specs/architecture.md`, a diff against that file shows no unintended deletion, and each component, data flow, interface, and dependency change in `plan.md` has a matching line.
