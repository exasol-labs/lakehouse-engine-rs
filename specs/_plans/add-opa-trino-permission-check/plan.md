# Plan: add-opa-trino-permission-check

## Summary

A CONNECTION payload with `permission_check` set to `OPA_TRINO` makes the adapter ask OPA, with the authorization input Trino sends, whether the querying Exasol user may read each table, and refuse the query unless OPA allows all of them (#750). Deployments that run Trino with OPA and the Lakekeeper OPA bridge keep their policies unchanged.

## Context

- Deployments with Trino, OPA, and Lakekeeper keep their access policies in OPA. The `LAKEKEEPER` mode asks Lakekeeper directly and misses every rule that lives only in OPA.
- The permission check has one enforcement point, `TableScanResolver::for_request`, which every pushdown shape passes before it loads a table (ADR `permission-check-runs-where-a-pushdown-first-reads-table-metadata`). This plan keeps it.
- Trino 476 asks `AccessCatalog` before `SelectFromColumns` for every table read (`AccessControlManager.checkCanSelectFromColumns`), and it lower-cases schema, table, and column names (`SchemaTableName`, `ColumnMetadata`).
- Trino 476 sends one request per table, with `context.identity.user`, `context.identity.groups`, and `resource.table` holding `catalogName`, `schemaName`, `tableName`, and `columns` (`OpaAccessControl`, `TrinoTable`, `TrinoIdentity`).
- Observed on this checkout's Lakekeeper stack (OPA 1.10.1, Lakekeeper v0.15.3), at `/v1/data/lakehouse/allow`:

  | Request | Answer |
  |---------|--------|
  | `opa.denied_column` with `secret` | `{"result":false}` |
  | `opa.denied_column` with `SECRET`, or `opa.DENIED_COLUMN` with `secret` | `{"result":true}` |
  | `opa_probe_tmp.sub.mixed_case`, stored as `Opa_Probe_Tmp.Sub.Mixed_Case` | `{"result":true}` |
  | A missing table | `{"result":false}` |
  | `AccessCatalog` for a user with one table grant, and for an unknown user | `{"result":true}`, `{"result":false}` |
  | The path `/v1/data/lakehouse/nope` | HTTP 200 `{}` |
  | The path `/v1/data/lakehouse` | HTTP 200 `{"result":{"allow":true}}` |

- Lakekeeper finds a table whatever the letter case of its name, and it refuses a second table whose name differs only in case (HTTP 409). A lower-cased name therefore names one table.
- Every pushdown carries each virtual column's source name in its column note (`vs-adapter/column-source-notes`), so all columns are known before any metadata is read.
- The architecture delta (`architecture.md` in this plan) adds OPA as an external dependency, the two payload fields, and OPA to the requests of the one catalog HTTP client.

## Features

| Feature | Status | Spec |
|---------|--------|------|
| vs-adapter/opa-permission-check | NEW | `vs-adapter/opa-permission-check/spec.md` |
| vs-adapter/lakekeeper-permission-check | CHANGED | `vs-adapter/lakekeeper-permission-check/spec.md` |
| connection/connection-credentials | CHANGED | `connection/connection-credentials/spec.md` |
| catalog/catalog-http-resilience | CHANGED | `catalog/catalog-http-resilience/spec.md` |
| file-planning/pushdown-format-neutral-resolution | CHANGED | `file-planning/pushdown-format-neutral-resolution/spec.md` |
| export/export-catalog-storage | CHANGED | `export/export-catalog-storage/spec.md` |

## Impact

No breaking change. A CONNECTION without `permission_check`, or with `LAKEKEEPER`, behaves as before.

New for an operator who sets `OPA_TRINO`:

- Each Exasol user is mapped to a Trino user name, and OPA decides every table the user queries. The CONNECTION's identity needs no `manage_grants`.
- Each pushdown that reads a new table sends one `AccessCatalog` request plus one request per new table.
- If OPA is down, every query on the virtual schema is refused.

Limits to document in `docs/security.md`:

- **A denied column refuses the whole table**, even for a query that does not read it. This is stricter than Trino (#751).
- **Trino row filters and column masks are not applied.** A user whom OPA allows a table sees every row and every value (#752).
- **Plain HTTP is accepted** for `opa_policy_uri`. The catalog bearer token then travels unencrypted, and anyone who can forge the answer can allow a read.
- **`opa_policy_uri` without `OPA_TRINO` checks nothing.** The adapter reports no error for it.
- **A source column renamed after the last `REFRESH`** reaches OPA under its old name, so a rule on the new name does not match. Run `ALTER VIRTUAL SCHEMA ... REFRESH` after a rename.
- An export through a CONNECTION with any `permission_check` stays refused.

## Implementation Design

- **`crates/lakehouse-catalog/src/opa.rs` (new)** owns Trino's OPA vocabulary: the request input, the operation names, the lower-casing, and the reading of an answer. Callers pass source-spelled names and get decisions back, so nothing outside this file knows the JSON or the letter-case rule. It exposes two free functions, like `lakekeeper.rs`:
  - one that validates `opa_policy_uri` without a request;
  - one that takes the `CatalogSession`, the address, the Trino catalog, the Trino user, and the tables with their columns, and returns whether the catalog is allowed and one `TableReadDecision` per table. It sends the `AccessCatalog` and the `SelectFromColumns` requests concurrently through `authed_post_json`, which already supplies the bearer token, timeout, retry, 64 KiB answer limit, and redaction.
- **`crates/lakehouse-engine/src/connection.rs`**: add `opa_policy_uri` and `opa_trino_catalog` to `FIELD_NAMES` (24 names), and read them with `policy_field`.
- **`crates/lakehouse-engine/src/adapter/permission.rs`**:
  - `PermissionSettings` becomes `Off` or one enabled variant that holds the `UserMapping` and the policy source, Lakekeeper or OPA. One pattern match per decision (connection rules, `authorize`, error wording) selects the mode.
  - `require_supported_kind` and `require_management_url` merge into one check of the kind, the URI, and the credentials: both modes need Iceberg REST, Lakekeeper needs the `/catalog` URI, and OPA needs a bearer.
  - The mapping errors name a Lakekeeper principal or a Trino user, depending on the mode.
  - The Trino catalog defaults to `creds.warehouse` when the check runs.
- **`crates/lakehouse-engine/src/adapter/column_notes.rs`**: `TableNotes` gains a method that returns every column's source name in declaration order, refused columns included. An unreadable note fails as it does in `declared_schema`.
- **`crates/lakehouse-engine/src/adapter/pushdown/`**: `TableScanResolver::for_request` takes each table's `InvolvedColumns` beside its identifier, from both callers (`pushdown/mod.rs`, `joins/mod.rs`), and `ScanCatalog::authorize` passes them on. Only the OPA mode reads them. `statement_state.rs` is unchanged.
- **`scripts/opa/lakehouse/policy.rego`**: deny `AccessCatalog` to one Trino user, and extend the column rule to the mixed-case table `opa.Denied_Mixed` with the column `Secret`, written in lower case in the rule. The vendored bridge stays unedited. A running `opa` container needs a restart to load the change.
- **`docker-compose.lakekeeper.yml`**: the proxy service gets `opa-via-proxy` in `extra_hosts`, so the request-count test can route OPA through the proxy log.
- **Docs**:

  | File | Change |
  |------|--------|
  | `docs/security.md` | New section for the OPA permission check: setup, what is sent, what is enforced, the limits of § Impact. Update the places that name only the Lakekeeper check, such as "Who can bypass the adapter" and "Out of scope" |
  | `docs/catalogs.md` | Rows for `opa_policy_uri` and `opa_trino_catalog`, and the new value of `permission_check` |
  | `docs/export.md`, `docs/index.md` | Name both permission checks |
  | `docs/developer_guide.md` | The two new policy rules |
  | `specs/testing.md` | The OPA fixture's users and the mixed-case table |
  | `specs/mission.md` | Core Capability 8, "Access control": add the OPA mode |

## Dead Code Removal

| Type | Location | Reason |
|------|----------|--------|
| Functions | `crates/lakehouse-engine/src/adapter/permission.rs` `require_supported_kind`, `require_management_url` | Merged into one connection check |
| Constant | `crates/lakehouse-engine/src/adapter/permission.rs` `REQUIRES_ICEBERG_REST` | The message names the active mode |
| Test field | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` `Case::policy_allows` | The new tests assert the policy's decision instead of recording it |

## Verification

### Scenario Coverage

| Scenario | Test Type | Test Location | Test Name |
|----------|-----------|---------------|-----------|
| Unusable OPA fields are rejected before any request | Integration | `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` (one row per defect), `crates/lakehouse-e2e/tests/e2e_local/direct_storage.rs` (catalog kind row) | `alter_connection_rotates_the_secret_and_keeps_the_grants`, `malformed_connections_are_rejected_at_create_virtual_schema` |
| OPA fields without OPA_TRINO have no effect | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the CONNECTION sets an unreachable `opa_policy_uri` and no `permission_check`, and every fixture table returns its rows) | `opa_fixture_tables_read_in_full_without_a_permission_check` |
| A user that user_mapping cannot map to a Trino user is refused before any request | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the CONNECTION names an unassumable role, so any other order shows an STS error) | `opa_check_refuses_an_unmappable_user_before_any_request` |
| The adapter sends Trino's authorization input for reading a table | Unit | `crates/lakehouse-catalog/src/opa_tests.rs` | `the_input_equals_the_one_trino_sends_for_reading_a_table` |
| The adapter sends Trino's authorization input for reading a table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the user holds a grant on `opa.Denied_Mixed`, so only the lower-case rule can refuse it) | `opa_check_applies_a_lower_case_rule_to_a_mixed_case_table` |
| The adapter sends Trino's authorization input for reading a table | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the bridge manages no catalog of the configured name, so only a sent `opa_trino_catalog` can cause the refusal) | `opa_check_sends_the_configured_trino_catalog_name` |
| OPA decides every table before the statement first reads it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (proxy log: one table read twice sends 2 OPA requests, a further table 2 more, with one token request) | `an_opa_checked_statement_asks_once_per_new_table` |
| OPA decides every table before the statement first reads it | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (each shape over the allowed and the denied table, compared with the rows and SQL of the unchecked virtual schema) | `opa_check_decides_every_query_shape` |
| A denial by OPA refuses the whole query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (a join with the denied table on each side, and the user whom the policy denies the catalog) | `opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog` |
| An OPA request without a boolean decision refuses the query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (an address that names no decision, one that names the package, and a closed port) | `opa_check_refuses_without_a_boolean_decision` |
| An OPA request without a boolean decision refuses the query | Unit (fault injection) | `crates/lakehouse-catalog/src/opa_tests.rs` (401 and 500 answers that echo the token, and `{"result":"true"}`) | `an_answer_that_is_not_a_boolean_decision_is_never_an_allow` |
| The OPA policy decides a live Exasol user's query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the CONNECTION logs in as a client without `manage_grants`; the test then revokes the grant on the second table and repeats the query) | `the_opa_policy_decides_each_fixture_tables_query` |
| The OPA policy decides a live Exasol user's query | Integration | `crates/lakehouse-e2e/tests/e2e_lakekeeper/opa.rs` (the owner of the view reads its rows, and a user without a grant is refused under their own Trino user name) | `opa_check_sees_the_user_who_queries_a_view_not_its_owner` |
| Invalid permission fields are rejected before the catalog is contacted | Integration | `crates/lakehouse-e2e/tests/e2e_local/credential_exposure.rs` (the unrecognized-value row expects both accepted values) | `alter_connection_rotates_the_secret_and_keeps_the_grants` |
| Every field a CONNECTION reader reads is known under every catalog kind | Unit | `crates/lakehouse-engine/src/connection_tests.rs` | `every_field_a_reader_reads_is_known` |
| Every catalog request kind is bounded and retried | Unit (fault injection) | `crates/lakehouse-catalog/src/opa_tests.rs` | `an_opa_request_answered_503_once_succeeds_at_the_second_attempt` |
| Every catalog request names the engine in its User-Agent | Unit | `crates/lakehouse-catalog/src/catalog_http_tests.rs` | The existing test at line 1221, unchanged |
| Every pushdown request shape plans each table from its file list and its column notes | Integration | `crates/lakehouse-e2e/tests/e2e_unity_test.rs` | `unity_delta_join_and_aggregate_pushdown_return_correct_rows` (unchanged) |
| A CONNECTION that sets permission_check is refused before any data is read | Integration | `crates/lakehouse-e2e/tests/e2e_local/export.rs` (an `OPA_TRINO` row, and an export with `opa_policy_uri` alone that succeeds) | `export_refuses_unwritable_connections_and_column_names` |

Logic tests beside them: `adapter/permission_tests.rs` for the mode parse, the connection rules, and the denial text of both modes, `adapter/column_notes_tests.rs` for the source names with a refused column, and `pushdown/scan_resolution_tests.rs` for the changed `for_request` arguments.

### Manual Testing

Run on the Lakekeeper stack (`make lakekeeper-up`) with `exapump sql`. `<payload>` is the stack's working CONNECTION payload for the warehouse `lakehouse_authz`, and `<opa>` is `http://opa:8181/v1/data/lakehouse/allow`. The user `LK_OPA_READER` maps to `lk.opa_reader@lakehouse.test`, whose Lakekeeper principal holds `select` on `opa.allowed` and `opa.denied_column`.

| Feature | Command | Expected Output |
|---------|---------|-----------------|
| vs-adapter/opa-permission-check | Create a CONNECTION with `<payload>` plus `"permission_check": "OPA_TRINO", "opa_policy_uri": "<opa>", "user_mapping": "lk.{{ user[3:]\|lower }}@lakehouse.test"` and a virtual schema over the namespace `opa`, then as `LK_OPA_READER` run `SELECT COUNT(*) FROM <vs>.ALLOWED` | `4` |
| vs-adapter/opa-permission-check | As the same user, `SELECT COUNT(*) FROM <vs>.DENIED`, then `SELECT ID FROM <vs>.DENIED_COLUMN` | Both fail. Each error names `LK_OPA_READER`, `lk.opa_reader@lakehouse.test`, and the table |
| vs-adapter/lakekeeper-permission-check | Create a CONNECTION with `"permission_check": "OPA"`, then a virtual schema over it | Fails, naming `OPA` and the accepted values `LAKEKEEPER` and `OPA_TRINO` |
| connection/connection-credentials | Create a CONNECTION with `"opa_policy_url": "<opa>"`, then a virtual schema over it | Fails with `unknown field 'opa_policy_url' (did you mean 'opa_policy_uri'?)` |
| catalog/catalog-http-resilience | `docker compose stop opa`, then the first query | Fails within 30 seconds, naming `<opa>` and no token. After `docker compose start opa`, the query returns `4` |
| file-planning/pushdown-format-neutral-resolution | Create a direct-storage virtual schema over a CONNECTION with `OPA_TRINO` | Fails with `permission_check = 'OPA_TRINO' requires the Iceberg REST catalog kind` |
| export/export-catalog-storage | `EXPORT (SELECT 1 AS A) INTO SCRIPT <schema>.LAKEHOUSE_EXPORT WITH CATALOG_CONNECTION = '<OPA_TRINO connection>' TABLE_NAME = 'opa.t_perm';` | Fails, naming the CONNECTION and `permission_check`. The table is not created |

### Checklist

Only the E2E tests that this change affects run, not the full suites.

| Step | Command | Expected |
|------|---------|----------|
| Build | `make cross-udf-build` | Exit 0 |
| Test (host) | `cargo test --workspace --lib` | 0 failures |
| Test (Lakekeeper E2E) | `make lakekeeper-up`, restart `opa`, then `cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test -- --test-threads=1 opa permission_check a_statement_sends_one_token` | 0 failures |
| Test (local E2E) | `cargo test --workspace --features lakehouse-e2e/exasol-e2e --test e2e_local -- --test-threads=1 alter_connection_rotates malformed_connections export_refuses_unwritable` | 0 failures |
| Lint and format | `make fmt-check lint` | 0 errors or warnings, no changes |
