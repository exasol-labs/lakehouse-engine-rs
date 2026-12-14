# Verification Report: add-lakekeeper-trino-opa-reference

## Verdict

| Result | Details |
|--------|---------|
| **PASS** | Trino with OPA access control runs in the Lakekeeper stack, and the differential cases pin today's differences against the engine. Every check is green. |
| Code review | 3 findings — 3 fixed |

| Check | Status |
|-------|--------|
| Build | ✓ |
| Tests | ✓ |
| Lint | ✓ |
| Format | ✓ |
| Scenario Coverage | ✓ |
| Manual Tests | ✓ |

## Test Evidence

### Coverage

| Type | Coverage % |
|------|------------|
| Unit | not measured |
| Integration | not measured |

The change adds test code and stack configuration only. No production code changes, so the coverage of the engine is unchanged.

### Test Results

| Type | Run | Passed | Ignored |
|------|-----|--------|---------|
| Unit (`cargo test --workspace`) | 2280 | 2278 | 2 |
| Unit (harness, `--test e2e_lakekeeper_test common::`) | 23 | 23 | 0 |
| Integration (`make test-e2e-lakekeeper`) | 70 | 70 | 0 |

The 2 ignored host tests are the existing micro-benchmarks `micro_bench::bench_emit_only` and `micro_bench::bench_scan_only`, which this change does not touch.

### Manual Tests

| Test | Result |
|------|--------|
| `make lakekeeper-down lakekeeper-up`: `opa` and `trino` reach `healthy` | ✓ |
| OPA `/v1/data/lakehouse/allow`, `SelectFromColumns` by the analyst's `sub`: `allowed` with `id, secret` → `{"result":true}`; `denied_column` with `id` → `{"result":true}`; `denied_column` with `secret` → `{"result":false}`; `denied` with `id` → `{"result":false}` | ✓ |
| Trino as the analyst with `X-Forwarded-Proto: https`: `SELECT count(*) FROM lakehouse_authz.opa.allowed` → `[[4]]` | ✓ |
| Trino as the analyst: `SELECT * FROM lakehouse_authz.opa.denied` → `errorName` `PERMISSION_DENIED`, "Cannot select from columns [amount, name, id, secret] in table or view lakehouse_authz.opa.denied" | ✓ |
| Trino as the analyst without `X-Forwarded-Proto: https` → `403 Authentication over HTTP is not enabled` | ✓ |
| `SHOW COLUMNS FROM lakehouse_authz.opa.denied_column` lists `secret`: the column rule denies reads only | ✓ |
| `docker stop` of `trino`, then `make test-e2e-lakekeeper E2E_CARGO_FLAGS=opa_differential` → fails with "Trino at http://localhost:28290/v1/info is unavailable" (slot 2) | ✓ |
| `docker stop` of `opa`, then the same → fails with "OPA at http://localhost:28391/health is unavailable" (slot 2) | ✓ |

## Tool Evidence

### Linter

```
cargo clippy --workspace --all-targets --all-features -- -D warnings
    Checking lakehouse-e2e v0.0.0 (.../crates/lakehouse-e2e)
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 3.93s
```

### Formatter

```
cargo fmt --all -- --check
(no output, exit 0)
```

## Scenario Coverage

No feature scenario is new or changed. Each requirement of the plan's Scenario Coverage table maps to a passing test.

| Domain | Feature | Scenario | Test Location | Test Name | Passes |
|--------|---------|----------|---------------|-----------|--------|
| testing | differential harness | Comparison finds a decision difference | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_reports_refused_against_allowed` | Pass |
| testing | differential harness | Comparison finds column-name and column-type differences, folding case only | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_reports_column_differences` | Pass |
| testing | differential harness | Rows compare as multisets unless ordered, decimals by value, NULL equals only NULL | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_rows` | Pass |
| testing | differential harness | An unlisted type fails the comparison | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_fails_on_an_unlisted_type` | Pass |
| testing | differential harness | A number in exponent form fails the comparison | `crates/lakehouse-e2e/tests/common/differential_tests.rs` | `compare_fails_on_a_number_in_exponent_form` | Pass |
| testing | Lakekeeper suite | The suite fails, not skips, when Trino or OPA is down | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `opa_setup` waits (manual stack-down runs above) | Pass |
| testing | OPA fixture | Trino's user maps to the analyst's Lakekeeper principal | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `trino_user_is_the_analysts_lakekeeper_principal` | Pass |
| testing | OPA fixture | Allowed table: both engines return the same result, unordered and ordered | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `opa_fixtures_through_trino_and_the_engine` (`allowed`, `allowed_ordered`) | Pass |
| testing | OPA fixture | Denied table: Trino refuses, the engine allows `(#750)` | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `opa_fixtures_through_trino_and_the_engine` (`denied`) | Pass |
| testing | OPA fixture | Denied column: other columns read alike, the denied column is refused by Trino `(#750)` | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` | `opa_fixtures_through_trino_and_the_engine` (`denied_column_without_secret`, `denied_column_with_secret`) | Pass |
| testing | Lakekeeper suite | Existing authz reconciliation also covers the `opa` namespace | `crates/lakehouse-e2e/tests/common/lakekeeper_authz_tests.rs` | `reconciliation_covers_the_namespace_of_every_fixture_table` | Pass |

## Notes

- The bridge's client holds `describe` and `manage_grants` on the `lakehouse_authz` warehouse. The plan named `manage_grants` only. The bridge resolves the warehouse id through `GET /catalog/v1/config?warehouse=`, which answered 404 to the bridge with `manage_grants` alone and 200 once it also held `describe`.
- Trino builds each `nextUri` with the `https` scheme that `X-Forwarded-Proto` claims, so the client rewrites it to `http` before following it. The developer guide states this for manual queries.
- The OPA service runs `openpolicyagent/opa:1.10.1-debug`, whose busybox `wget` serves the healthcheck, with `--disable-telemetry`. `LAKEKEEPER_SCOPE=catalog` is set, because the realm defines no `lakekeeper` scope. Trino runs `trinodb/trino:476` with the image's own healthcheck. Both are the versions the bridge tag tests against.
- The `ordered` flag of every case is asserted against the query's `ORDER BY`, which closes the review finding recorded as D11.
- Until #750, any engine error in a differential case panics, naming the query. No engine error counts as a refusal.
- `LAKEKEEPER_CATALOG_URI_INTERNAL` moved into `common/lakekeeper.rs`, because the OPA fixture would have been its third copy. The Lakekeeper and Azure suites import it from there.
- `specs/testing.md` § E2E suites now states that the Azure stack starts without Trino and OPA, because it shares the Lakekeeper overlay but lists its own services.
