# Code Review Findings: add-lakekeeper-trino-opa-reference

## Summary
- Files reviewed: 25, plus the vendored `scripts/opa/lakekeeper-bridge/`
- Total findings: 3

The vendored bridge is unedited: the git blob hash of each of its 13 files equals the blob of the same path under `authz/opa-bridge/policies` at Lakekeeper tag `v0.13.1` (commit `1f6a1fb6ee0ef78d5cb0ca5a96837ee579a03f1c`, as `PROVENANCE.md` states), and no file is missing or extra. It is wired through `opa.policy.uri` to `data.lakehouse.allow`, which calls `data.trino.allow`, and configured only through the `opa` service's environment. The harness unit tests pass: `cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test common::` gives 22 passed, 0 failed.

## Findings

### crates/lakehouse-e2e/tests/common/opa_fixture.rs

#### [DEPENDENCY_CYCLE] `opa_fixture` and `lakekeeper_authz` import each other
- Location: `opa_fixture.rs` line 18 (`use super::lakekeeper_authz::Principal;`); `lakekeeper_authz.rs` lines 19-22 (`use super::opa_fixture::{ANALYST, BRIDGE, ...}`)
- Issue: `lakekeeper_authz` takes the OPA tables, the namespace, the seed function, and the `ANALYST` and `BRIDGE` principals from `opa_fixture`, and `opa_fixture` takes `Principal` from `lakekeeper_authz`. The two modules form a dependency cycle. The only reason `opa_fixture` depends on `lakekeeper_authz` is the two principal constants, and every other principal (`OPERATOR`, `READER_A`, `READER_B`, `CHECKER`) is already defined in `lakekeeper_authz.rs`, where `PRINCIPALS` lists them.
- Fix: Move the `ANALYST` and `BRIDGE` constants, with their doc comments, from `crates/lakehouse-e2e/tests/common/opa_fixture.rs` to `crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs` next to `CHECKER`. Delete `use super::lakekeeper_authz::Principal;` from `opa_fixture.rs`, drop `ANALYST` and `BRIDGE` from the `use super::opa_fixture::{...}` list in `lakekeeper_authz.rs`, and in `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa_differential.rs` import `ANALYST` from `crate::common::lakekeeper_authz` instead of `crate::common::opa_fixture`.

### crates/lakehouse-e2e/tests/common/differential.rs

#### [UNTESTED_ERROR_PATH] `canonical_number` rejection and negative zero are untested
- Location: `canonical_number`, lines 179-207
- Issue: The function asserts that a value is a plain decimal number (`'{text}' is not a plain decimal number`) and maps `-0.0` to `0`, as its doc comment states. No case in `differential_tests.rs` reaches either branch: `compare_rows` only feeds well-formed, non-zero values. A value Trino or Exasol sends in exponent form, such as `1e21`, takes the untested failure path.
- Fix: In `crates/lakehouse-e2e/tests/common/differential_tests.rs`, add to the `compare_rows` case table a row `"negative zero equals zero"` with Trino amount `json!("-0.00")` and engine amount `json!("0")`, expected equal. Add a test `compare_fails_on_a_number_in_exponent_form`, marked `#[should_panic(expected = "is not a plain decimal number")]`, that compares Trino row `[json!(1), json!("1e3"), json!("a")]` against the same engine row with `columns_trino` and `columns_engine` column lists.

### scripts/keycloak-realm-iceberg.json

#### [STALE_DESCRIPTION] The bridge client's description names only `manage_grants`
- Location: client `lakehouse-opa-bridge`, `description`
- Issue: The description says the bridge "needs manage_grants on the lakehouse_authz warehouse". `provision_authz_fixture` grants it `describe` and `manage_grants` on the warehouse, because the bridge resolves the warehouse id through `/catalog/v1/config`, which answers 404 without `describe`. The description states half of the required grants.
- Fix: In `scripts/keycloak-realm-iceberg.json`, change the `lakehouse-opa-bridge` description's clause "which needs manage_grants on the lakehouse_authz warehouse" to "which needs describe (to resolve the warehouse id) and manage_grants on the lakehouse_authz warehouse".
