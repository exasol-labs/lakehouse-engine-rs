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
| `LH_TRINO_PORT` | `28090` | `28090 + 100·N` | Trino (Lakekeeper overlay) |
| `LH_OPA_PORT` | `28191` | `28191 + 100·N` | OPA (Lakekeeper overlay) |
| `LH_UNITY_PORT` | `18080` | `18080 + 100·N` | Unity Catalog (Unity overlay) |
| `COMPOSE_PROJECT_NAME` | the checkout's directory name | `lakehouse-engine-N` | Compose project, and so container and volume names |
| `LH_NETWORK` | `lakehouse-engine` | `lakehouse-engine-N` | Docker network name |
| `LH_SUBNET_PREFIX` | `10.84` | `10.(84+N)` | First two octets of the network's `/16` and of every fixed service IP |

## Trino and OPA reference

`make lakekeeper-up` also starts Trino with OPA access control. The Lakekeeper suite runs the same
query through Trino and through the engine and compares the access decision, the columns, and the
rows.

- **Catalog**: Trino's one catalog, `lakehouse_authz`, reads the Lakekeeper warehouse of the same
  name as the operator client, with SeaweedFS's static keys.
- **Policies**: Trino asks OPA at `/v1/data/lakehouse/allow`, the custom rules in
  `scripts/opa/lakehouse/`. They allow what the vendored Lakekeeper OPA bridge allows at
  `/v1/data/trino/allow`, except reading the column `secret` of `lakehouse_authz.opa.denied_column`.
  `scripts/opa/PROVENANCE.md` names the bridge's source.
- **Users**: the Trino user is the `sub` claim of the caller's Keycloak token, and the bridge checks
  the grants of the Lakekeeper principal `oidc~<sub>`.
- **Querying as the analyst**: Trino authenticates a bearer token only over a secure connection, so
  a client on the plain HTTP port sends `X-Forwarded-Proto: https`, and rewrites the `https://` of
  each `nextUri` to `http://`:

```sh
TOKEN=$(curl -s http://localhost:28080/realms/iceberg/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=lakehouse-opa-analyst \
  -d client_secret=lakehouse-opa-analyst-secret | jq -r .access_token)
curl -s -H "Authorization: Bearer $TOKEN" -H 'X-Forwarded-Proto: https' \
  http://localhost:28090/v1/statement -d 'SELECT count(*) FROM lakehouse_authz.opa.allowed'
```

The analyst's grants exist once the Lakekeeper suite has provisioned its fixture.

## Two stacks side by side

Two checkouts on one host, such as two git worktrees, can each run a stack. The second stack needs
its own ports, Compose project, network, and subnet, because Docker refuses two networks with
overlapping subnets. Give the second checkout a stack slot from 1 to 9 in its gitignored
`local.mk`. Every `make` target in that checkout then uses the slot's column of the table above:

```sh
echo 'LH_STACK_SLOT := 1' > local.mk
make e2e-up test-e2e
```
