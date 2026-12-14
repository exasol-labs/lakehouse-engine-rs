# Plan Review Findings: add-lakekeeper-trino-opa-reference

## Summary
- Axes checked: 4/4
- Total findings: 11 (Blockers: 2, Findings: 9)
- Intent Fidelity blockers: 0

## Intent Fidelity

Every item of #749's scope list maps to a requirement row: stack, the two custom rules, the harness, the four fixtures, the Trino check of every fixture, the docs, and the fail-not-skip contract. Nothing beyond the issue is added except a fixture guard, which `specs/testing.md` § Correctness oracles permits. One gap follows.

#### [INTENT_GAP] FINDINGS
- Location: intent.md § Directions D6; plan.md § Requirements, "Differential harness"
- Issue: #749 says "Row order is ignored unless the query has `ORDER BY`." D6 replaces that with a hand-set per-case flag: "Each case names whether its rows are ordered". Nothing ties the flag to the query. A case that has `ORDER BY` but is marked unordered compares as a multiset and passes on wrongly ordered rows, which the issue rules out.
- Fix: In plan.md § Requirements "Differential cases", add that the case table asserts, for every case, that the `ordered` flag equals whether the query text contains `ORDER BY` (case-insensitive). Keep D6's choice not to parse SQL inside the harness.

## Feasibility

#### [HIDDEN_DEPENDENCY] BLOCKER
- Location: plan.md § Requirements, "Trino service"; § Verification, Manual Testing ("Trino as the analyst", plain `http://localhost:28090`)
- Issue: The plan configures "JWT authentication ... over plain HTTP", and both the manual commands and `trino.rs` reach Trino over plain HTTP. Trino's documentation (`security/jwt.html`) says: "Using TLS and a configured shared secret is required for JWT authentication." `admin/properties-http-server.html` says: "All authentication requires secure connections using TLS and HTTPS or process forwarding enabled." It also says `http-server.authentication.allow-insecure-over-http` "is automatically set to `false` with active authentication". As planned, Trino refuses the analyst's bearer token on the HTTP port, or does not start without the shared secret. Then no differential case can run. Lakekeeper's own Trino and OPA test setup at `v0.13.1` (`examples/access-control-advanced/trino/config.properties`, `tests/docker-compose-trino-opa-overlay.yaml`) sets `http-server.process-forwarded=true` and `internal-communication.shared-secret`, and puts a TLS proxy in front of Trino.
- Fix: In plan.md § Requirements "Trino service", add `internal-communication.shared-secret` to the configuration areas. Choose one transport and name it: either `http-server.process-forwarded=true`, with `trino.rs` and the manual `curl` commands sending `X-Forwarded-Proto: https`, or an HTTPS listener with a self-signed keystore, with the client skipping certificate validation. Rule out `allow-insecure-over-http=true`, because the interview answer requires that "Trino validates a Keycloak JWT per query". Update the Manual Testing commands to match. Since mounting `scripts/trino/etc/` replaces the image's whole `etc`, also list the node and single-coordinator settings that directory must then hold.

#### [HIDDEN_DEPENDENCY] BLOCKER
- Location: plan.md § Requirements, "OPA fixture" ("The Lakekeeper helpers it needs, such as the warehouse id, table id, and grant reconciliation, become `pub` in `lakekeeper_authz.rs`, and none is copied"); § Dead Code Removal
- Issue: Making the helpers `pub` cannot work, because they are bound to the authz fixture's own tables and principals. `AuthzFixture::table_id` panics for any table outside its `table_ids` map ("'{table}' is not a fixture table"), and that map holds only `authz_alpha`, `authz_beta`, and the three seeded `e2e` tables. `set_user_assignments` reconciles only the hard-coded `ALL_SCOPES` constant, which has no `opa` namespace and no `opa` table. `register` is private, and `PRINCIPALS` is a fixed array of four. Granting the analyst `select` on `opa.allowed` with `Scope::Table("allowed")` panics, and adding the `opa` tables to `ALL_SCOPES` makes every `provision_authz_fixture` run depend on the `opa` tables existing. Scope keys are also bare table names with no namespace. The plan leaves this design decision open while it states the change as a visibility edit.
- Fix: In plan.md § Requirements "OPA fixture", state how reconciliation is generalized, for example: `set_user_assignments` takes the scopes it reconciles as an argument (the authz fixture passes today's `ALL_SCOPES`, and the OPA fixture passes the warehouse, the `opa` namespace, and its four tables), and the id lookups take a namespace and table pair, or the OPA fixture keeps its own id map built through the same now-`pub` resolve helpers (`table_uuid`, `namespace_uuid`, `register`, `whoami_id`). Name the existing tests whose call sites change. Update § Dead Code Removal if a helper's signature changes.

#### [HIDDEN_DEPENDENCY] FINDINGS
- Location: plan.md § Requirements, "OPA service" (environment list)
- Issue: The vendored `policies/configuration.rego` at `v0.13.1` requests the bridge's token with `"scope": object.get(env, "LAKEKEEPER_SCOPE", "lakekeeper")`. `scripts/keycloak-realm-iceberg.json` defines no client scope named `lakekeeper`. Its scopes are `email`, `profile`, `offline_access`, `phone`, `address`, `roles`, `acr`, `basic`, `microprofile-jwt`, `web-origins`, `saml_organization`, `organization`, `role_list`, and `catalog`, and every existing client's default scopes include `catalog`. Lakekeeper's own overlay sets `LAKEKEEPER_SCOPE` explicitly, because its realm defines that scope. The plan's environment list omits `LAKEKEEPER_SCOPE` and `LAKEKEEPER_TOKEN_ENDPOINT` by name, so the bridge asks for a scope that the realm does not hold.
- Fix: In plan.md § Requirements "OPA service", list every variable the bridge reads by name: `LAKEKEEPER_URL`, `LAKEKEEPER_TOKEN_ENDPOINT`, `LAKEKEEPER_CLIENT_ID`, `LAKEKEEPER_CLIENT_SECRET`, `LAKEKEEPER_SCOPE` set to a scope that the `lakehouse-opa-bridge` client holds (for example `catalog`), `TRINO_LAKEKEEPER_CATALOG_NAME`, and `LAKEKEEPER_LAKEKEEPER_WAREHOUSE`.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: plan.md § Requirements, "OPA service" ("a pinned multi-arch `openpolicyagent/opa` image", "A healthcheck probes `/health`"); § Dependencies
- Issue: The vendored policies use Rego v1 syntax (`if` and `contains` without `import rego.v1`), and the bridge README starts OPA with `--v1-compatible`. So an OPA release before 1.0 fails to load them. The plan pins no version range. Lakekeeper tests the bridge at `v0.13.1` with `openpolicyagent/opa:1.10.1` and `trinodb/trino:476`. The plan also does not say what runs the OPA healthcheck. Compose runs the probe inside the container, and this overlay already notes that Lakekeeper's distroless image has no curl.
- Fix: In plan.md § Dependencies, require OPA 1.x and prefer the versions the bridge tag tests against (`openpolicyagent/opa:1.10.1`, `trinodb/trino:476`), or state why others are chosen. In § Requirements "OPA service", name the healthcheck mechanism and check that it exists in the pinned image, for example the image's debug variant or a probe from `scripts/e2e-stack.sh` `wait`.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: plan.md § Dependencies ("because the stack also runs on Apple Silicon and on the Nano arm64 CI leg")
- Issue: The `E2E (Nano, arm64)` leg runs the local suite only (`.github/workflows/ci.yml`, `e2e` matrix). `e2e-lakekeeper` runs on `ubuntu-latest` alone, and `specs/testing.md` § Make targets and CI says "Only the Nano leg runs an E2E suite on arm64 in CI." The multi-arch requirement still holds for Apple Silicon, but the CI reason is wrong.
- Fix: In plan.md § Dependencies, drop "and on the Nano arm64 CI leg" and keep Apple Silicon as the reason.

#### [UNSTATED_ASSUMPTION] FINDINGS
- Location: intent.md § Directions D2 ("a batched URI would bypass the column deny")
- Issue: Trino's OPA documentation says the batched URI serves filtering operations, which send a list under `action.filterResources`. `SelectFromColumns` is not one of them and always goes to `opa.policy.uri`. A batched URI that points at the bridge's `data.trino.batch` would skip the wrapper only for `FilterColumns`, which governs metadata listings, not reads. The no-batched-URI choice can stay, but its stated reason is not what the docs describe. Trino also calls `opa.policy.uri` once per item for filtering operations without a batched URI. The wrapper's rule only matches `SelectFromColumns`, so `secret` stays visible in `SHOW COLUMNS` and `information_schema.columns`.
- Fix: Reword D2: without a batched URI every check, filtering included, reaches the wrapper's `allow`, so one rule set decides both reads and listings. A batched URI would let `FilterColumns` bypass the wrapper. Add one line to plan.md § Requirements "Custom rules" saying the column rule denies reads only and leaves `secret` listed in column metadata, or extend it to `FilterColumns` where `resource.table.column == "secret"`.

## Requirement Quality

#### [REQUIREMENT_CONFLICT] FINDINGS
- Location: plan.md § Requirements, "Differential cases" ("Each pinned difference carries `(#750)`, so #750 changes it to 'no difference'"); § Verification rows `denied_column_with_secret` and `filtered`
- Issue: #750 lists "Column-level decisions (#751)" and "Row filters (#752)" as out of scope. It also says it "sends **all** of the table's columns. A table with a denied column is therefore refused even when the query doesn't read that column." So after #750, `denied_column_with_secret` already matches (both refuse), `denied_column_without_secret` becomes a difference (the engine refuses and Trino allows) until #751, and `filtered` stays a difference until #752. The interview chose to pin the differences, and that stands. The issue attached to each pinned difference is what is wrong.
- Fix: In plan.md § Requirements "Differential cases" and the § Verification rows, tag each pinned difference with the issue that removes it: the denied table `(#750)`, the denied column `(#751)`, the filtered table `(#752)`. Add one sentence saying #750 turns `denied_column_without_secret` into a pinned difference until #751.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: plan.md § Requirements, "Differential harness" and "Trino client"
- Issue: (1) The plan defines when a Trino error counts as a refusal and makes every other Trino error panic, but it never says how an engine (Exasol) error becomes an outcome. If every Exasol error counts as "refused", then after #750 any engine failure on the denied table matches Trino's refusal and passes. (2) "Values compare by type: decimals by numeric value and strings exactly" does not cover `bigint`. Trino returns it as a JSON number and the engine declares it `DECIMAL(20,0)` (`scan-types/type-mapping`), so it is unclear whether the comparison is numeric, textual, or fails.
- Fix: In plan.md § Requirements "Differential harness", add: an engine outcome is refused only when the Exasol error text matches a pattern the harness names (to be set from #750's refusal message, and until then no engine error is a refusal and any engine error panics, naming the query). Extend the value rule to `bigint` compared to `DECIMAL(20,0)` by integer value. Add matching rows to the `compare_rows` unit case table.

#### [AMBIGUOUS_REQUIREMENT] FINDINGS
- Location: plan.md § Requirements, "Custom rules" ("`rowFilters` returns the expression `region = 'EU'` for `lakehouse_authz.opa.filtered`")
- Issue: Trino's OPA documentation requires the row-filter endpoint to return an array of `{"expression": "<clause>"}` objects. The plan does not give that shape, and it does not say what the endpoint returns for every other table.
- Fix: Reword to: `rowFilters` is a set whose only member, for table `lakehouse_authz.opa.filtered`, is `{"expression": "region = 'EU'"}`, and which is empty for every other table. Add the expected OPA answer for both cases to the Manual Testing row "OPA bridge and custom rules".

#### [COMPLETENESS_GAP] FINDINGS
- Location: plan.md § Verification, row `opa_suite_fails_when_trino_or_opa_unavailable`; § Checklist row "E2E (stack down)"
- Issue: Probing an unreachable URL "like `lakekeeper_suite_fails_when_stack_unavailable`" restates that existing test, because `wait_for_trino` and `wait_for_opa` would just call `stack::wait_for_url`, which that test already proves panics. The test does not show that the differential test waits for Trino and OPA. The checklist step `make lakekeeper-down && make test-e2e-lakekeeper` fails at Exasol or Lakekeeper first, so it cannot show "naming the unavailable service" for Trino or OPA.
- Fix: In plan.md § Requirements "Trino client", build `wait_for_trino` and `wait_for_opa` on `stack::wait_for_url`, and have `opa_differential` call both before its first query. Drop `opa_suite_fails_when_trino_or_opa_unavailable`. Change the Checklist row to stop only those services (`docker compose ... stop trino`, then the same for `opa`), run `make test-e2e-lakekeeper`, and expect the failure message to name that service's URL.

## Design Depth

No objection on design. One harness module owns the comparison and its list of normalizations, and one client module owns Trino's protocol and error mapping. The cases add no third place where a normalization can hide. No ADR objection: intent.md holds no `ADR: yes` direction. No architecture-drift objection: `specs/architecture.md` lists the Makefile targets but not the services in each E2E stack, and the plan adds no target. No ADR conflict: `099-add-lakekeeper-permission-check` concerns the adapter's permission check, and this plan leaves the adapter unchanged. The `can_read_assignments` requirement the plan cites matches `vs-adapter/lakekeeper-permission-check` Background. The bridge's `manage_grants` on the warehouse meets it, because `manage_grants` on a table inherits from its parent in the OpenFGA model at `v0.13.1`.
