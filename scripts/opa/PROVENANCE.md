# Lakekeeper OPA bridge provenance

`lakekeeper-bridge/` is the Lakekeeper OPA bridge, copied unedited.

| Field | Value |
|-------|-------|
| Repository | https://github.com/lakekeeper/lakekeeper |
| Tag | `v0.13.1` |
| Commit | `1f6a1fb6ee0ef78d5cb0ca5a96837ee579a03f1c` |
| Path | `authz/opa-bridge/policies` |
| License | Apache-2.0 |

The tag moves with `LH_LAKEKEEPER_IMAGE` in `docker-compose.lakekeeper.yml`: a Lakekeeper image upgrade re-vendors the bridge of the same tag. The bridge is configured only through the `opa` service's environment and never edited. The custom rules sit beside it in `lakehouse/`.
