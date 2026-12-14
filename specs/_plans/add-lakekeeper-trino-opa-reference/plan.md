# Plan: add-lakekeeper-trino-opa-reference

## Summary

This plan adds Trino with OPA access control to the Lakekeeper E2E stack. OPA runs the Lakekeeper OPA bridge plus one custom column rule. A differential harness runs one query through Trino and through the engine and reports every difference in the access decision, column names, column types, and rows. Three fixtures (allowed, denied, denied column) pin today's results, so the OPA permission mode (#750) and its column-level follow-up (#751) can prove they match Trino (#749).

## Context

- #750 adds an OPA permission mode that must make the same access decisions, and return the same rows, as Trino against the same Lakekeeper and OPA. Proving that needs Trino in the test stack and a harness that runs one query through both engines.
- The bridge is the Lakekeeper repository's `authz/opa-bridge/policies`. At tag `v0.13.1`, the version of the stack's `quay.io/lakekeeper/catalog` image, it maps the Trino user `X` to the Lakekeeper principal `oidc~X` (`policies/trino/user.rego`). It decides by sending `/management/v1/action/batch-check` requests with an `identity`, authenticated as its own client-credentials client (`policies/lakekeeper/check.rego`). Its `policies/configuration.rego` maps one Trino catalog to one warehouse through `TRINO_LAKEKEEPER_CATALOG_NAME` and `LAKEKEEPER_LAKEKEEPER_WAREHOUSE`.
- The bridge decides at table level and defines no column rule. #750's E2E asserts that it refuses a table with a denied column even when the query does not read that column, which needs a Trino-side denied column to compare against.
- #749 also asks for a custom row-filter rule and a filtered fixture. Only row-filter support (#752) uses them, and #750 lists row filters as out of scope, so they move to #752.
- Checking another identity's grant through `batch-check` needs `can_read_assignments`, for example `manage_grants` on the warehouse (`vs-adapter/lakekeeper-permission-check` Background). The bridge's client therefore needs such a grant.
- The existing Lakekeeper suite already runs Keycloak, Lakekeeper with OpenFGA, the `lakehouse_authz` warehouse, and grant helpers in `crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs`. Other tests reset the grants of the existing reader and checker principals (`set_assignments`), so a fixture that relies on their grants would interfere with those tests.
- The change adds no adapter code and no feature behavior. No feature spec and no section of `specs/architecture.md` changes, so this plan has no spec delta and no architecture delta. `specs/testing.md` and `docs/developer_guide.md` change in the implementation (§ Requirements).

## Features

| Feature | Status | Spec |
|---------|--------|------|
| None: test infrastructure only | none | none |

## Impact

- Developers: `make lakekeeper-up` also starts OPA and Trino, and `make test-e2e-lakekeeper` fails when either is down. Two new host ports, `LH_TRINO_PORT` (28090 + 100·N) and `LH_OPA_PORT` (28191 + 100·N), follow the stack-slot scheme.
- A running Lakekeeper stack needs `make lakekeeper-down lakekeeper-up` once, because Keycloak imports the realm, which now holds two new clients, only at container creation.
- CI: the required `E2E (Lakekeeper)` job pulls the Trino and OPA images and runs two more services next to Exasol, so it takes longer. Trino's JVM heap is capped so the services fit on the runner together.
- Users of the engine: none. No adapter, scan, or install behavior changes.
- Breaking changes: none.

## Requirements

| Requirement | Details |
|-------------|---------|
| Vendored bridge | Copy `authz/opa-bridge/policies` from Lakekeeper tag `v0.13.1` to `scripts/opa/lakekeeper-bridge/`, unedited, with `scripts/opa/PROVENANCE.md` naming the repository, tag, commit, path, and license, and stating that the tag moves with `LH_LAKEKEEPER_IMAGE`. |
| Custom rules | `scripts/opa/lakehouse/policy.rego`, package `lakehouse`. `allow` holds when `data.trino.allow` holds and the request is not a `SelectFromColumns` on `lakehouse_authz.opa.denied_column` whose column list holds `secret`. |
| OPA service | `docker-compose.lakekeeper.yml` adds `opa`: a pinned multi-arch `openpolicyagent/opa` image (`LH_OPA_IMAGE`) serving `scripts/opa/` on port 8181, published on `LH_OPA_PORT`, at fixed IP `.0.35`. It reads `LAKEKEEPER_URL=http://lakekeeper:8181`, the internal Keycloak token endpoint, the bridge client's id and secret, and `TRINO_LAKEKEEPER_CATALOG_NAME` and `LAKEKEEPER_LAKEKEEPER_WAREHOUSE`, both `lakehouse_authz`. A healthcheck probes `/health`. |
| Trino service | `docker-compose.lakekeeper.yml` adds `trino`: a pinned multi-arch `trinodb/trino` image (`LH_TRINO_IMAGE`) with its whole configuration directory mounted from `scripts/trino/etc/`, published on `LH_TRINO_PORT`, at fixed IP `.0.36`, depending on healthy `lakekeeper`, `keycloak`, and `opa`. Because the mount replaces the image's `etc`, the directory holds every file a single-node coordinator needs: `node.properties`, `jvm.config` with a capped heap, `config.properties`, `log.properties`, `access-control.properties`, and `catalog/lakehouse_authz.properties`. `config.properties` makes the node a coordinator that also schedules work on itself, and sets JWT authentication against the Keycloak realm's JWKS URL with the user taken from the token's `sub`. It also sets `internal-communication.shared-secret`, which Trino requires once authentication is on. Trino accepts authentication only over a secure connection, so the transport is `http-server.process-forwarded=true` on the plain HTTP port, and every client request, from `trino.rs` and from the manual commands, sends `X-Forwarded-Proto: https`. `http-server.authentication.allow-insecure-over-http=true` is ruled out, because it would let a request bypass the JWT check. `access-control.properties` selects OPA access control with the policy URI `http://opa:8181/v1/data/lakehouse/allow` and no batched URI. The catalog file defines one Iceberg catalog `lakehouse_authz` over the Lakekeeper REST catalog `http://lakekeeper:8181/catalog`, warehouse `lakehouse_authz`, authenticated with the operator client's credentials, reading SeaweedFS with the warehouse's static keys, path-style. The implementation confirms each property name against the pinned Trino release's documentation, and confirms the forwarded-HTTPS transport against the running container before it writes the client. |
| Keycloak clients | `scripts/keycloak-realm-iceberg.json` adds two service-account clients, shaped like `lakehouse-checker`: `lakehouse-opa-bridge`, the bridge's identity, and `lakehouse-opa-analyst`, the one Trino user of the differential cases. |
| Stack script and Make | `scripts/e2e-stack.sh` starts and waits for `opa` and `trino` in the `lakekeeper` stack only. The `azure` stack lists its services and stays unchanged. The Makefile defines and exports `LH_TRINO_PORT` and `LH_OPA_PORT` through `lh_port`. |
| OPA fixture | The authz fixture in `crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs` grows to cover the OPA tables, so one reconciliation owns every grant of the `lakehouse_authz` warehouse. `provision_authz_fixture` seeds three tables idempotently in namespace `opa` of `lakehouse_authz`, through the shared seed path: `allowed`, `denied`, and `denied_column`. All three share one row shape: `id` long, `name` string, `amount` decimal(10,2), and `secret` string. `ALL_SCOPES` adds `Scope::Namespace("opa")` and the three tables, whose bare names collide with no existing fixture table. The fixture's `namespace_ids` and `table_ids` add their ids, and `PRINCIPALS` adds the analyst and the bridge principals, so `register` and `whoami_id` cover them. `provision_authz_fixture` then sets the analyst's grants to `select` on `allowed` and `denied_column` and nothing on `denied`, and the bridge client's grants to `manage_grants` on the warehouse. No signature changes, so no existing call site changes. The existing tests that reconcile the reader, checker, and mapped principals now also clear any grant those principals hold on the OPA scopes. `crates/lakehouse-e2e/tests/common/opa_fixture.rs` holds the OPA-only parts: the table and principal constants, the analyst's token, and the virtual schema `LK_OPA_LAKEHOUSE` over namespace `opa`. It creates that virtual schema through the shared harness, with the operator's client credentials, static storage keys, and no `permission_check`. |
| Trino client | `crates/lakehouse-e2e/tests/common/trino.rs`: `wait_for_trino` and `wait_for_opa` panic naming the service and its URL when it does not answer. `query(principal, sql)` sends the statement with the principal's Keycloak bearer token, follows `nextUri` until the result completes, and returns the harness outcome. A Trino error whose `errorName` is the access-denied name observed from a live denial is a refusal. Any other error panics, naming the query and the error name. No token or secret appears in a panic message. |
| Differential harness | `crates/lakehouse-e2e/tests/common/differential.rs`. An outcome is either refused, with a message, or allowed, with columns (name, type) and rows. `compare(trino, engine, order)` returns every difference it finds: the decision, the column names, the column types, and the rows. The module doc lists every normalization: column names compare case-folded, because Exasol uppercases undelimited names. Each Trino type maps to the Exasol type `scan-types/type-mapping` declares for it (`bigint`, `varchar`, `decimal(p,s)`). Values compare by type: decimals by numeric value and strings exactly. `NULL` equals only `NULL`. Rows compare as multisets unless the case marks them ordered. A type outside the list fails the comparison and names the type. There is no other normalization or exclusion. |
| Differential cases | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs`, declared in `e2e_lakekeeper_test.rs`. One case table renders each query's `{table}` once per engine (`lakehouse_authz.opa.<t>` and `LK_OPA_LAKEHOUSE.<T>`) and asserts both the Trino outcome against the seeded rows and the exact difference list. Each pinned difference carries the issue that removes it: the denied table and reading the denied column `(#750)`, because #750 refuses both. #750 sends all of a table's columns, so it turns the case that does not read the denied column into a pinned difference `(#751)`, which #751 removes. |
| `specs/testing.md` | § E2E suites: the Lakekeeper stack row adds Trino and OPA with the Lakekeeper OPA bridge. § Failure contract: the Lakekeeper suite fails when Trino or OPA is down. § Correctness oracles: a fourth row oracle, the same query through Trino with OPA access control over the same warehouse, compared through the differential harness, whose module doc lists every normalization. § Fixtures: the bridge is vendored unedited from the Lakekeeper tag of the stack's image, and the custom rules sit beside it. § Per-run cloud resources, Lakekeeper: the Trino user is a Keycloak service account's `sub`, and the bridge authenticates as its own client. |
| `docs/developer_guide.md` | The settings table gains `LH_TRINO_PORT` and `LH_OPA_PORT`. A new section "Trino and OPA reference" covers four points: the Trino catalog `lakehouse_authz` and its warehouse; the OPA paths `/v1/data/lakehouse/allow` and the bridge's `/v1/data/trino/allow`; the user mapping (the Trino user is the JWT `sub`, which the bridge maps to `oidc~<sub>`); and how to run a query as the analyst. |

## Dependencies

- Images: `trinodb/trino` and `openpolicyagent/opa`, each pinned to a release tag that publishes amd64 and arm64 images, because the stack also runs on Apple Silicon and on the Nano arm64 CI leg.
- Lakekeeper OPA bridge policies at tag `v0.13.1`, vendored.
- No new Rust crate. The Trino client uses the `reqwest` and `serde_json` that `lakehouse-e2e` already depends on.

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| None | none | The change adds a reference environment and replaces nothing. The OPA grants extend the one authz fixture instead of copying its reconciliation. |

## Verification

### Scenario Coverage

No feature scenario is new or changed. The table maps each requirement to its proof.

| Requirement | Test Type | Test Location | Test Name |
|-------------|-----------|---------------|-----------|
| Comparison finds a decision difference | Unit | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_reports_refused_against_allowed` |
| Comparison finds column-name and column-type differences, folding case only | Unit | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_reports_column_differences` (case table) |
| Comparison of rows: multiset unless ordered, decimals by value, NULL only equals NULL | Unit | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_rows` (case table) |
| An unlisted type fails the comparison | Unit | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_fails_on_an_unlisted_type` |
| The suite fails, not skips, when Trino or OPA is down | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `opa_suite_fails_when_trino_or_opa_unavailable` (probes an unreachable URL with each wait, like `lakekeeper_suite_fails_when_stack_unavailable`) |
| Trino's user maps to the analyst's Lakekeeper principal | Integration (fixture guard) | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `trino_user_is_the_analysts_lakekeeper_principal`: `whoami_id(analyst)` equals `oidc~` plus the `sub` claim of the analyst's token, and Trino's `SELECT current_user` as the analyst returns that `sub` |
| Allowed table: both engines return the same result, unordered and ordered | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `opa_fixtures_through_trino_and_the_engine`, rows `allowed` and `allowed_ordered`: no difference |
| Denied table: Trino refuses, the engine allows | Integration | same file | same test, row `denied`: one decision difference `(#750)` |
| Denied column: other columns are read alike, and the denied column is refused by Trino | Integration | same file | same test, rows `denied_column_without_secret` (no difference) and `denied_column_with_secret` (one decision difference `(#750)`) |

### Manual Testing

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| Stack | `make lakekeeper-down lakekeeper-up && docker compose -f docker-compose.yml -f docker-compose.lakekeeper.yml ps opa trino` | Both services `running (healthy)` |
| OPA bridge and custom rules | `curl -s localhost:28191/v1/data/lakehouse/allow -d @<input>` with the input of a `SelectFromColumns` on `lakehouse_authz.opa.allowed` by the analyst's `sub`, then the same with table `denied_column` and column `secret` | `{"result":true}`, then `{"result":false}` |
| Trino as the analyst | `curl -s -H "Authorization: Bearer $TOKEN" -H 'X-Forwarded-Proto: https' localhost:28090/v1/statement -d "SELECT count(*) FROM lakehouse_authz.opa.allowed"`, following `nextUri` | The count of the seeded rows |
| Trino denial | The same with `SELECT * FROM lakehouse_authz.opa.denied` | An error whose `errorName` is Trino's access-denied name |

### Checklist

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test | `cargo test --workspace` | 0 failures |
| E2E | `make lakekeeper-up test-e2e-lakekeeper` | 0 failures |
| E2E (stack down) | `make lakekeeper-down && make test-e2e-lakekeeper` | The suite fails, naming the unavailable service |
| Lint | `make fmt-check lint` | 0 errors or warnings |
| Format | `make fmt-check` | No changes |
