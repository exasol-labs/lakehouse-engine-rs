# Plan Review Findings: add-export-permission-check

## Summary
- Axes checked: 4/4
- Total findings: 9 (Blockers: 2, Findings: 7)
- Intent Fidelity blockers: 1

## Intent Fidelity

#### [INTENT_GAP] BLOCKER
- Location: plan.md § Impact, § Requirements ("Export ID", "Check in the writer"), intent.md § Directions D7
- Issue: The one-way hash hides the secret of someone else's export. It does not stop a user who picks the secret. A user with only `create` can call the writer directly in create mode with a self-chosen `export_secret`, which creates the table with the hash of that secret as its `lakehouse.export-id`. Every later direct call with the same writer spec passes the `create_table` check, gets HTTP 409 on creation, matches the ID, and appends (`create_table` and `created_by_export` in `crates/lakehouse-catalog-write/src/iceberg_write.rs`). Lakekeeper is never asked for `commit`, and the path stays open for the life of the table. The issue asks that "Calling the writer directly does not skip the check" and maps append to `commit`. The plan claims the opposite of the real behavior: "A user with only `create` on a namespace can export into a new table, but not append to it afterwards." D7 names only readers of the generated SQL.
- Fix: In intent.md D7, state that a user with `create_table` can also choose the secret in a direct call, and can therefore append without `modify` to any table that user created this way, with no time limit. Correct the "but not append to it afterwards" bullet in plan.md § Impact to cover `EXPORT` statements only, and add the limit to the `docs/security.md` row of § Requirements (§ Who can bypass the export script and § What the check does not enforce). Report it to the user as an open question, because the interview presented the hash as closing the append-without-`modify` gap. Do not switch to `commit` on takeover without the user's answer, since the interview rejected it.

#### [INTENT_GAP] FINDINGS
- Location: intent.md § Directions, plan.md § Requirements (`docs/export.md` row)
- Issue: A parallel export that fails after its first writer created the table leaves an empty or partly filled table (`docs/export.md` § When an export fails). The CONNECTION's identity owns that table, so a user with only `create` cannot rerun the export: the rerun is an append and is refused for `commit`. The interview accepted the refusal of a second export after a successful one. No direction covers the failed first one, and the current docs advise a rerun.
- Fix: Add a direction that a user with only `create` cannot rerun a failed parallel export into the table it left behind, and needs `modify`, a dropped table, or `SINGLE_COMMIT` from the start. Add § When an export fails to the `docs/export.md` row of plan.md § Requirements with that statement.

Checked without objection: all five scope bullets of the issue, the four interview answers (refuse `OPA_TRINO`, nearest existing parent, one-way hash, second export refused), and scope creep. The module move, the batch-check generalization, and the namespace lookup split are each justified in § Adjacent Code.

## Feasibility

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: export/export-permission-check/spec.md § "A direct call of the writer does not skip the check", plan.md § Verification (first bullet under Scenario Coverage)
- Issue: The delta requires that the check names the user who runs the `SELECT` "also when the call sits in a view that belongs to a user with the grant". The plan says this is proved only for the adapter's pushdown and tells the implementer to "stop and ask the user" if it is false. A security requirement therefore rests on an unproven platform behavior, and intent.md does not list it.
- Fix: Prove it before implementation with the current build. The writer's missing-grant refusal already names the current user, so call `LAKEHOUSE_EXPORT` with a forged writer spec from a view, as a user other than the view's owner, where the CONNECTION grant is missing, and read the name in the error. Record the observed result as a fact in plan.md § Context and drop the stop-and-ask sentence. If it cannot be run now, add the assumption and its fallback to intent.md § Directions.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Requirements ("Export ID"), intent.md § Directions D7
- Issue: "Query on a live Exasol which users can read the generated writer SELECT in the statement audit and profiling views, and state the result in `docs/security.md`" postpones the fact that decides how much the secret protects. The plan has no branch for the case that users without DBA rights can read other users' statements.
- Fix: Run the query now, with a DBA, the exporting user, and an unrelated user. Put the observed list of readers in plan.md § Context, and reword D7 to name those readers. If an unrelated user can read the statement, raise it with the user before implementation.

Checked without objection: `sha2` is a dependency of the engine crate. The named tests, fixtures, and capture variable exist. `CatalogSession` offers the table and namespace lookups the plan splits. The deepest-parent check is satisfiable, because a `create` grant on the parent also holds for the levels created below it. The mapping can run before AWS STS, because the role is assumed only when the target opens its session.

## Requirement Quality

#### [COMPLETENESS_GAP] BLOCKER
- Location: plan.md § Verification (Scenario Coverage), export/export-permission-check/spec.md § "A direct call of the writer does not skip the check"
- Issue: The delta requires that "a grant that is revoked before a writer opens the table refuses that writer", and D5 depends on it. No row or bullet of the Verification section tests a revoked grant. `specs/testing.md` § Testing strategy requires it: "Access control is proved end to end: an allowed user, a denied user, a query over several tables where only some are granted, a view, and a revoked grant."
- Fix: Extend the `export_permission_checks_a_direct_writer_call` bullet in plan.md § Verification: after the granted user's direct writer call succeeds, revoke the grant, run the identical call again, and expect the refusal and no new snapshot. Also run a full `EXPORT` of that user after the revocation and expect the refusal for `commit`.

#### [COMPLETENESS_GAP] FINDINGS
- Location: export/export-permission-check/spec.md § "The export refuses the permission fields that the adapter refuses"
- Issue: The payload list claims parity with `CREATE VIRTUAL SCHEMA` but omits three payloads the adapter refuses: `OPA_TRINO` without a `user_mapping` or with one that does not compile, `OPA_TRINO` with an `opa_row_filters_uri` that is not a valid address, and `OPA_TRINO` without a `token` or a `client_id` and `client_secret` pair. For the last one, the check order in plan.md yields the export's own `OPA_TRINO` refusal instead of the adapter's error, and neither artifact says so. The `/catalog` case also names no catalog kind, although `CREATE VIRTUAL SCHEMA` gives a different error under Iceberg REST than under `LAKEKEEPER`.
- Fix: Add the first two payloads to the GIVEN step and to the test's case table. For `OPA_TRINO` without catalog authentication, state which error the export gives, in the GIVEN step or in § "An export through an OPA_TRINO CONNECTION is refused". In the THEN step, name the reference as `CREATE VIRTUAL SCHEMA` of the Iceberg REST catalog kind.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: export/export-permission-check/spec.md § "A refused export writes nothing and names the user, the target, and the missing action"
- Issue: The error "SHALL name ... its target, which is the table, the namespace, or the warehouse". For a warehouse, the export knows the CONNECTION's `warehouse` value and the ID from the catalog's configuration answer. The step does not say which one the error shows, so no exact assertion follows from it.
- Fix: State that a warehouse target is named by the CONNECTION's `warehouse` value, and assert that value in the `x.t` case of `export_permission_new_namespace_needs_create_namespace_on_the_nearest_parent`.

#### [REQUIREMENT_CONFLICT] FINDINGS
- Location: export/export-permission-check/spec.md, against specs/export/export-iceberg-table/spec.md § Background
- Issue: The recorded Background states that before it reads any source row "the export makes catalog calls only: it authenticates, checks whether the table exists, and, when it does not, creates every missing level of the namespace". Under the check, the export also calls the Lakekeeper management API at that point, and a refused export creates no level. The plan has no delta for this feature.
- Fix: Add an `export/export-iceberg-table/spec.md` delta that changes this Background bullet to refer to export/export-permission-check for the check that precedes the namespace creation. Add the feature as CHANGED to plan.md § Features.

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Verification (Checklist)
- Issue: The change moves the parsing of the OPA fields and the Trino user mapping out of the adapter, rewords the shared mapping error, and changes the grant helper that provisions the OPA fixture. The checklist runs `export_permission`, `export_write`, `permission_check`, and `authz_batch_check_fixtures`. None of these filters selects the tests of `e2e_lakekeeper/opa.rs`, although the project rules require every affected E2E test to run.
- Fix: Add a checklist row `make test-e2e-lakekeeper E2E_TEST_ARGS='opa::'` with 0 failures.

Checked without objection: `speq plan validate` passes. The deltas hold no paths, crates, functions, types, or fields, no issue numbers, and no narration. Background has four bullets. The removed scenario title matches the recorded one. The unreachable, non-2xx, and unreadable answers fall under the fault-injection exception of `specs/testing.md` § Coverage rule.

## Design Depth

[no objection — axis checked: the evidence follows]

- Duplication: § Adjacent Code records the policy parsing, `lakekeeper_batch_check`, `ensure_namespace`, and the E2E grant helper. A search for other parsing of the permission fields found only the export's own refusal, which § Dead Code Removal lists.
- Design: the policy module has one responsibility and two callers, and the export imports nothing from the adapter. The export owns the mapping from export step to Lakekeeper action, and `lakehouse-catalog` owns the request and answer format.
- ADR: D1 is the only `ADR: yes` direction. It names criterion 4 and a real rejected alternative, the signed writer spec. The ADR digest holds permission-check ADRs for pushdowns only, so the search result is correct.
- Architecture: the BASE hash equals the current `specs/architecture.md`. A line diff of the three CHANGED sections shows only the intended edits, and no line is lost. The delta contains the `§ Data Flow` entry that D1 names, and the new component, dependency, and secret that plan.md states.
- ADR conflicts: none. The plan keeps `export-has-no-final-commit-per-writer-commits` and `export-commit-loop-rechecks-writer-tag`, and D5 follows from the first.
