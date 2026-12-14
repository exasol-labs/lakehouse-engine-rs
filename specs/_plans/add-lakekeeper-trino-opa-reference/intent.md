# Intent: add-lakekeeper-trino-opa-reference

## Interview

- Q: Until the OPA mode (#750) lands, the engine's virtual schema runs with no permission check, so it returns every row of the denied and denied-column fixtures where Trino refuses. What do the tests assert on the engine side?
  A: B. Compare every fixture through both engines, and pin today's differences (the engine allows, Trino refuses) as expected differences that the issue removing each one flips to equal.
  Rejected: A (full comparison on the allowed table only, plus a unit test of the comparison), C (Trino only, no engine leg until #750).
- Q: The custom column rule makes one column of one table unreadable. Deny the column, or mask it to NULL?
  A: A. Deny: a wrapper policy that Trino calls allows a request only when the bridge allows it and the request does not read the denied column.
  Rejected: B (a column-masking rule that returns NULL).
- Q: How do the Lakekeeper OPA bridge's Rego policies get into the stack?
  A: A. Vendor the `authz/opa-bridge/policies` of the Lakekeeper tag that matches the stack's Lakekeeper image, with a `PROVENANCE.md`, configured only through environment variables and never edited.
  Rejected: B (download the policies at stack start).
- Q: The bridge maps a Trino user X to the Lakekeeper principal `oidc~X`. Which identities do the differential queries run as?
  A: B. Keycloak service accounts: Trino validates a Keycloak JWT per query, so the Trino user is the client's subject.
  Rejected: A (plain user names sent in a header to an unauthenticated Trino).
- Q: What is the Trino catalog name?
  A: A. The name of the Lakekeeper warehouse it reads, so #750's `opa_trino_catalog` default applies.
  Rejected: B (a different name, for example `lakekeeper`).
- Q: Do Trino and OPA start in every `make lakekeeper-up`, or in a separate overlay with its own suite and CI job?
  A: A. In every `make lakekeeper-up`, with Trino's heap capped to fit next to Exasol.
  Rejected: B (a separate overlay, stack, and CI job).
- Q: The row-filter rule and the filtered fixture serve only row-filter support (#752), and #750 lists row filters as out of scope. Keep them in #749 as the issue says, or move them to #752?
  A: Move the row-filter rule and the filtered fixture to #752.
  Rejected: keep them in #749.

## Directions

- [D1] Trino calls one custom OPA package for `allow`, which delegates to the bridge's `allow`; the bridge allows by OR of rules, so a column deny needs a wrapper above it.
- [D2] Trino is configured with no batched policy URI, so every check reaches the wrapper's `allow`; a batched URI would bypass the column deny.
- [D4] Two new Keycloak clients, the bridge's own and one querying analyst; the existing checker and reader principals have grants that other tests reset.
- [D5] The fixtures share one row shape and sit in their own namespace `opa` of the `lakehouse_authz` warehouse, read by their own virtual schema; standalone fixtures need their own namespace (`specs/testing.md` § Fixtures).
- [D6] Each case names whether its rows are ordered; the harness compares unordered rows as multisets, so it does not parse SQL to find `ORDER BY`.
- [D7] The harness's normalizations cover only the fixture's column types, and an unlisted type fails the comparison instead of passing it unnormalized.
- [D8] The custom Rego rules get no `opa test` unit tests; the Trino leg of the E2E cases proves them, and a second runner adds a toolchain for two rules.
- [D9] Trino authenticates JWTs on its plain HTTP port behind `http-server.process-forwarded=true`, and clients send `X-Forwarded-Proto: https`; Trino accepts authentication only over a secure connection, and this avoids a keystore.
- [D10] The OPA grants extend the one authz fixture (its scopes, ids, and principals) instead of a second fixture; reconciliation is bound to that fixture's scope list, and a copy would duplicate it.
- [D11] Each case's `ordered` flag is set by hand, and nothing yet checks it against `ORDER BY` in the query text, so a mislabeled case compares as a multiset (review finding, unresolved).
- [D12] The OPA and Trino image versions are left to the implementation; the vendored policies need OPA 1.x, and the bridge tag tests against `openpolicyagent/opa:1.10.1` and `trinodb/trino:476` (review finding).
- [D13] Multi-arch images are needed for Apple Silicon only; `E2E (Lakekeeper)` runs on amd64 in CI, so the plan's Nano arm64 reason is wrong (review finding).
- [D14] D2's reason is inexact: `SelectFromColumns` never uses the batched URI, which serves filtering only; the denied column stays listed in column metadata, because the wrapper denies reads only (review finding).
