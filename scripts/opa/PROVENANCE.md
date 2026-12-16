# Lakekeeper OPA bridge provenance

`lakekeeper-bridge/` is the Lakekeeper OPA bridge, copied unedited.

| Field | Value |
|-------|-------|
| Repository | https://github.com/lakekeeper/lakekeeper |
| Tag | `v0.15.3` |
| Commit | `b347211addeb40ff50755776f79ab45e48bc8210` |
| Path | `authz/opa-bridge/policies` |
| License | Apache-2.0 |

The tag moves with `LH_LAKEKEEPER_IMAGE` in `docker-compose.lakekeeper.yml`: a Lakekeeper image upgrade re-vendors the bridge of the same tag. The bridge is configured only through the `opa` service's environment and never edited. The custom rules sit beside it in `lakehouse/`.
