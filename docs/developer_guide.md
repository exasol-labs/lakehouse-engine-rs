[lakehouse-engine](../README.md) › [Docs](index.md) › Developer guide

---

# Developer guide

This page is for working on the engine from a checkout: the local Docker stack and the end-to-end
tests that run against it. To deploy a released engine, read [Install](install.md) instead. The
rules for writing tests live in [`specs/testing.md`](../specs/testing.md).

## Local stack

`make e2e-up` starts the local stack and waits until it is healthy. The stack runs Exasol, SeaweedFS,
an Iceberg REST catalog, and a forward proxy. On arm64 hosts it runs Exasol Nano, because
`exasol/docker-db` is amd64-only. `make e2e-down` removes the stack with its volumes.

Every E2E suite has its own `make <stack>-up` and `make <stack>-down` targets. The suite table in
[`specs/testing.md`](../specs/testing.md) lists them.

You can reach the stack's Exasol from your machine at `localhost:28563`. Install a build to it with
the [BucketFS one-line command](install.md#exasol-asapp-docker-or-on-premise-bucketfs).

## End-to-end tests

The `test-e2e*` targets build the `.so`. They never start their stack, so bring the stack up
first. If no Exasol is reachable, a suite **fails, never skips**:

```sh
make e2e-up
make test-e2e
make e2e-down
```

To run only some tests of a suite, pass the test binary's arguments in `E2E_TEST_ARGS`: name
filters, which run every test whose name contains one of them, and flags such as `--exact` or
`--skip`. A suite then provisions only the fixtures those tests use:

```sh
make test-e2e-lakekeeper E2E_TEST_ARGS='opa::supported_row_filter opa::an_unsupported'
make test-e2e-lakekeeper E2E_TEST_ARGS='--exact opa::an_unsupported_row_filter_refuses_the_query'
```

Always run a suite through its `make` target, never as a bare `cargo test`. Only `make` exports
the ports of the checkout's [stack slot](#two-stacks-side-by-side), and a test that finds them
unset fails, naming the variable. A script that runs Compose or a test binary itself reads them
with `eval "$(make -s print-stack-env)"`.

## Stack settings

The Makefile exports these host-side settings to Compose and to the test binaries. A variable you
set explicitly wins over the default:

| Variable | Slot 0 (default) | Slot N | Sets |
|---|---|---|---|
| `LH_EXASOL_PORT` | `28563` | `28563 + 100·N` | Exasol SQL |
| `LH_BUCKETFS_PORT` | `22581` | `22581 + 100·N` | BucketFS |
| `LH_SEAWEEDFS_PORT` | `19000` | `19000 + 100·N` | SeaweedFS S3 |
| `LH_REST_PORT` | `18181` | `18181 + 100·N` | Iceberg REST |
| `LH_KEYCLOAK_PORT` | `28080` | `28080 + 100·N` | Keycloak (Lakekeeper overlay) |
| `LH_LAKEKEEPER_PORT` | `28181` | `28181 + 100·N` | Lakekeeper (Lakekeeper overlay) |
| `LH_OPA_PORT` | `28191` | `28191 + 100·N` | OPA (Lakekeeper overlay) |
| `LH_UNITY_PORT` | `18080` | `18080 + 100·N` | Unity Catalog (Unity overlay) |
| `COMPOSE_PROJECT_NAME` | the checkout's directory name | `lakehouse-engine-N` | Compose project, and so container and volume names |
| `LH_NETWORK` | `lakehouse-engine` | `lakehouse-engine-N` | Docker network name |
| `LH_SUBNET_PREFIX` | `10.84` | `10.(84+N)` | First two octets of the network's `/16` and of every fixed service IP |

## OPA

`make lakekeeper-up` also starts OPA with the vendored Lakekeeper OPA bridge
(`scripts/opa/PROVENANCE.md`) and the custom rules in `scripts/opa/lakehouse/`.

- **Policy**: `/v1/data/trino/allow` is the bridge's decision, with the
  [generic-table rule](security.md#generic-tables) at its `allow_managed` extension point.
  `/v1/data/lakehouse/allow` allows the same, except two rules. Nobody may read the column `secret`
  of `lakehouse_authz.opa.denied_column` or of `lakehouse_authz.opa.denied_mixed`, which is stored
  as `Denied_Mixed` with the column `Secret`.
  The user `lk.opa_catalog_denied@lakehouse.test` may not access the catalog `lakehouse_authz`. A
  request has the shape of Trino's OPA access-control request. Restart the `opa` service after an
  edit of a policy file.
- **Users**: the request's user is the `sub` claim of a Keycloak token, and the bridge checks the
  grants of the Lakekeeper principal `oidc~<sub>`. The analyst client `lakehouse-opa-analyst` may
  read `opa.allowed` and `opa.denied_column`.

The analyst's grants exist once the Lakekeeper suite has provisioned its fixture. A decision for the
analyst, with `<sub>` the `sub` of a `lakehouse-opa-analyst` token:

```sh
curl -s http://localhost:28191/v1/data/lakehouse/allow -d '{"input": {
  "context": {"identity": {"user": "<sub>", "groups": []}},
  "action": {"operation": "SelectFromColumns", "resource": {"table": {
    "catalogName": "lakehouse_authz", "schemaName": "opa", "tableName": "denied_column",
    "columns": ["secret"]}}}}}'
```

## Two stacks side by side

Two checkouts on one host, such as two git worktrees, can each run a stack. The second stack needs
its own ports, Compose project, network, and subnet, because Docker refuses two networks with
overlapping subnets. Give the second checkout a stack slot from 1 to 9 in its gitignored
`local.mk`. Every `make` target in that checkout then uses the slot's column of the table above:

```sh
echo 'LH_STACK_SLOT := 1' > local.mk
make e2e-up test-e2e
```
