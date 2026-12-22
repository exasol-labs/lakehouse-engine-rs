# Testing

This file states how tests prove the behavior that the feature specs (`specs/<domain>/<feature>/spec.md`) describe, how the end-to-end (E2E) suites are built and run, and how operators clean up after them. It states no feature behavior. Benchmark rules live in `bench/requirements.md`.

## Testing

### Coverage rule

- Every scenario in a feature spec has at least one E2E test, with two exceptions. A unit test alone proves a scenario of pure computation with no I/O. A fault-injection test alone proves a failure scenario that no E2E test can produce, such as a timeout, a cut-off answer, a transient failure and its retries, or an unreachable host. A host test that reads fixture files or lists a store proves no scenario.
- A test that implements a scenario carries one `/// Scenario: <title>` line per scenario (`AGENTS.md` § Code style). A unit test carries the line only when it is the scenario's one proof.
- An E2E test proves what a user sees through Exasol SQL. A unit test proves a property that Exasol SQL cannot observe. A unit test over a synthesized request proves a state that no well-formed Exasol request can reach.
- An E2E suite holds no requirement of its own. Behavior that an E2E test finds and no feature spec states goes into a feature spec.

### Test tiers

- Unit tests run on the host and live in a sibling `_tests.rs` file (`AGENTS.md` § Code style).
- Host tests are unit tests, fault-injection tests against a fake server, compile-time contract tests, and the scan UDF tests below. There is no other host integration tier. A host test that reads a catalog or a remote object store, or chains adapter modules to prove behavior, is an E2E test in the wrong place.
- Scan UDF tests run `run()` on the host through `exasol_udf_sdk::test_support::TestContext` (`EmitPolicy`, `NextPolicy`).
- A crate's host tests under `tests/` build into one binary, `tests/it/main.rs`, because each test binary statically links the whole engine. A new test file is a module declared there. A top-level `tests/*.rs` file is a separate target for a test that needs its own process.
- The `it` binary runs its tests as parallel threads of one process. A test writes files only under its own `tempfile::tempdir()`. A test that asserts on process-global state shares one lock with every test that mutates that state, or keeps its own binary.
- E2E tests live in `crates/lakehouse-e2e`, which does not depend on the engine crates, so no E2E binary links or rebuilds the engine. Each suite is a `[[test]]` target whose `required-features` names its cargo feature, so a plain `cargo test` never builds a suite. A suite's make target runs it as `cargo test --workspace --features lakehouse-e2e/<feature> --test <binary>`, with the ports of the checkout's stack slot exported, and passes `E2E_TEST_ARGS` to the test binary. A local-stack test that finds a port variable unset fails, naming it, instead of reaching another checkout's stack.
- Every host cargo run selects the whole workspace and narrows with `--lib`, `--test`, or a name filter, because `-p` or `--exclude` changes the enabled dependency features and compiles a second copy of the dependency graph. `make cross-udf-build` is the one exception: it builds with `-p lakehouse-engine`, so the shipped `.so` carries no feature that only a test crate enables.
- `make lint` runs clippy with `--all-targets --all-features`, because `required-features` hides the E2E targets otherwise. Only `lakehouse-e2e` declares features, and they enable no dependency feature.

### Testing strategy

- There are two layers. E2E tests prove user-visible behavior against the real stack. Unit tests cover pure logic: parsing, mapping, validation, building requests, and reading answers. Each behavior is tested at one layer. A coverage gap is closed by a unit test of pure logic, never by a multi-module host test or a fake.
- A fake server injects only the faults an E2E test cannot produce (§ Coverage rule). There is at most one fake per external system. A fault-injection test proves how the engine reacts to a fault. It never proves how the external system behaves, because a fake encodes an assumption about that system, not the system.
- A unit test has one unit, plain inputs, and expected outputs. It does no I/O, writes no file, starts no server, asserts nothing on a fake's request log or call order, and reads no source file.
- A unit test that pins a rule uses an input that fails under the wrong rule.
- No test restates standard-library behavior.
- No production function exists only so a test can inject a value.
- Access control is proved end to end: an allowed user, a denied user, a query over several tables where only some are granted, a view, and a revoked grant.

### Test code

Test code gets the same design care as production code. A test reads as the one behavior it proves: its body holds only the inputs and expectations that set it apart from its neighbors, and the setup it shares with them lives in a support module.

- An area keeps its shared test helpers in a test-only support module, in a file ending in `test_support_tests.rs` in the area's directory. A crate's `tests/` binaries share theirs in a module directory under `tests/`. A new test starts from the helpers there.
- A helper that a second test file needs moves into its area's support module. A helper that one file uses stays in that file.
- A helper that a second crate needs lives in the support module of the crate that owns the built type. That crate exports the module behind a `test-support` feature, which dependents enable only under `[dev-dependencies]`. `vs-expression` exports the request-JSON node builders this way.
- A support module opens with a one- or two-line doc comment that says what it builds, so a reader can pick the right module without reading it whole.
- Tests build request JSON, column nodes, Exasol types, file entries, scan specs, and join specs through the support builders, not as inline JSON or struct literals. A literal spells out every field, so a field added later edits every test instead of one builder.
- A builder defaults every value that most tests share. A test sets only the values its behavior depends on.
- The change that writes the second copy of a setup block, fixture, or assertion helper extracts it into a shared helper in the same change.
- Variants of one scenario are rows of one case table, not copies of one test body.
- A constructor on a production type serves tests only when production code calls it too. A constructor that only tests call is a test helper and lives in the support module.
- A test-only helper that unwraps a production type's private payload lives in its area's support module and is never `pub`.

### E2E suites

| Suite | Cargo feature | Test binaries | Make targets | CI job (check name) | Stack | In `release` needs |
|-------|---------------|---------------|-------------|---------------------|-------|--------------------|
| Local Docker | `exasol-e2e` | `e2e_local` | `make e2e-up test-e2e` | `e2e` (`E2E`, plus one check per older Exasol version and `E2E (Nano, arm64)`) | Exasol, SeaweedFS, Iceberg REST catalog, forward proxy (`docker-compose.yml`) | yes |
| Lakekeeper | `lakekeeper-e2e` | `e2e_lakekeeper_test` | `make lakekeeper-up test-e2e-lakekeeper` | `e2e-lakekeeper` (`E2E (Lakekeeper)`) | Local Docker stack plus Lakekeeper, its PostgreSQL database, Keycloak, OpenFGA, and OPA with the Lakekeeper OPA bridge | yes |
| Unity Catalog | `unity-e2e` | `e2e_unity_test` | `make unity-up test-e2e-unity` | `e2e-unity` (`E2E (Unity)`) | SeaweedFS, Exasol, forward proxy, OSS Unity Catalog (`docker-compose.unity.yml`) | yes |
| Azure | `azure-e2e` | `e2e_azure_test` | `make azure-up test-e2e-azure` | `e2e-azure` (`E2E (Azure)`) | Lakekeeper stack without OPA, plus a real ADLS Gen2 account | no |
| Glue | `glue-e2e` | `e2e_glue_test` | `make glue-up test-e2e-glue` | `e2e-glue` (`E2E (Glue)`) | Local Exasol and forward proxy plus a real AWS Glue Data Catalog and S3 bucket | no |
| Cloud (opt-in) | `cloud-e2e` | `cloud_e2e_test` | none | none | A real Exasol cluster plus the AWS Glue Iceberg REST catalog | no |

- A new test module of the Local Docker suite is declared in `crates/lakehouse-e2e/tests/e2e_local/main.rs`. A module file the suite does not declare never compiles and never runs.
- Each suite runs with `--test-threads=1`, because all tests of one binary share one provisioning.
- Within one test, the cases of a case table run on several sessions at once through `case_failures` or `map_cases`, because a case mostly waits for Exasol's UDF VMs. Such a case changes nothing another case reads. A case that writes shared state, counts proxy-log lines, reads its own session's profile, or runs an export stays in a serial loop.

### Failure contract

- Every suite except `cloud-e2e` fails, and never skips, when its stack, a credential variable, or its cloud account is unavailable.
- A missing or empty credential variable fails the suite with a message that names the variable and never its value. The Glue suite checks its variables before it creates any cloud resource.
- The Lakekeeper suite fails when the stack reports an authorization backend other than OpenFGA.
- A fork pull request receives no repository secrets, so when they run, the Azure and Glue jobs fail naming the missing variable.
- `cloud-e2e` is the one opt-in suite. It skips, naming the absent variable, when its AWS or assume-role variables are unset or `GLUE_CATALOG_URI` is not a standard `https://glue.<AWS_REGION>.amazonaws.com/` endpoint, and then it makes no network call.
- No test asserts a latency threshold. The cloud performance smoke test records its query duration for manual inspection.

### Shared harness

- `crates/lakehouse-e2e/tests/common/e2e_harness.rs` is the one scan-path provisioning: the SLC install, the `.so` upload, the scripts, and the virtual schema. Every E2E binary uses it, so the script DDL is identical across binaries, and no binary re-declares it.
- The harness installs the scripts in their production shape: `LAKEHOUSE_SCAN` as a SCALAR script with dynamic EMITS over the uploaded `.so`, `LAKEHOUSE_DISTRIBUTE_FILES` as a LUA SET script with no `.so`, and the adapter script.
- The harness grants `ACCESS ON CONNECTION ... FOR SCRIPT` to `CURRENT_USER` after the last `CREATE OR REPLACE` of the CONNECTION or a script, because a replacement drops the grant. It skips the grant for `SYS`, which Exasol refuses and which holds every CONNECTION implicitly.
- A binary passes its virtual schema names and properties as explicit parameters. A parameter it does not supply is omitted from `CREATE VIRTUAL SCHEMA`, never emitted empty.
- Each binary runs one stack setup plus one lazy setup per fixture, so a name filter provisions only the fixtures it uses.
- The shared virtual schema DDL sets `ALLOW_HTTP = 'true'`.
- A test reads a failing statement's error text only through `error_text`, which asserts the error status and names the statement or case.
- Async fixture work runs on the harness's one shared Tokio runtime. Only a teardown that runs from `Drop` builds its own runtime, on its own thread.
- Every seed writes through the one shared seed-catalog configuration, which selects the storage backend. No suite forks the table create, write, and commit logic.
- No E2E code uses `lakehouse-engine`, `lakehouse-catalog`, or `vs-expression`, because the suites treat the deployed `.so` as a black box. A name the engine emits into pushed SQL is a test-owned constant, so renaming it in the engine fails the test.
- The harness resolves fixture file lists in the test process through iceberg-rust's scan planner (`resolve_fixture_files`) and returns harness-owned types.

### Exasol session client

- Every suite drives Exasol through `ExaConn` in `crates/lakehouse-e2e/tests/common/exasol_ws.rs`.
- Exasol applies `resultSetMaxRows` to one statement only, so the client caps a result set only for a statement sent with `try_execute_capped`, and a connection carries no cap. A cap reaches the adapter as a pushdown `limit` that `EXPLAIN VIRTUAL` cannot see (`docs/debugging-pushdown.md`), so a test that inspects plan shape stays uncapped.
- The client fetches until it holds the `numRows` that the result-set metadata reports, and fails when a fetch returns zero rows while rows remain.
- Suites that send credential-bearing DDL connect with `connect_redacting`, whose failure messages omit the SQL and the Exasol response. The local Docker suite keeps the SQL for debugging.

### Correctness oracles

- An E2E test asserts only on what Exasol shows: the pushdown SQL from `EXPLAIN VIRTUAL`, the returned rows, the column metadata in the `SYS` views, and the error text of a failing statement. Three cases are exceptions: a fixture guard, a proxy-log count, and the adapter's debug log.
- A scenario about how many catalog, storage, or STS requests the adapter sends is proved by counting request lines in the local forward proxy's log after a mark. `count_proxy_requests` in `crates/lakehouse-e2e/tests/common/stack.rs` does this. Exasol shows no request counts, so the proxy is the oracle.
- A scenario about a value that the adapter collects and no plan reads, such as a join leg's distinct-value counts, is proved by the adapter's debug log. `crates/lakehouse-e2e/tests/common/script_output.rs` creates an adapter schema whose script sets `%udf_debug_level debug`, and the session names the stack's `script-output` service in `SCRIPT_OUTPUT_ADDRESS`. The service is a socat listener on the stack's Docker network, so Exasol reaches it on Linux and Docker Desktop alike, and it accepts one connection per UDF instance. The test reads what it received from its container log.
- No E2E assertion uses engine code to compute or judge its expected value. A credential check compares against the secrets the test supplied, not against the engine's redaction logic.
- Tests do not re-verify iceberg-rust, DataFusion, Arrow, or Parquet. The row oracles guard their integration with the engine. The one exception: a workaround for an open issue in one of these libraries has a unit test asserting the limitation still holds, so the upgrade that lifts it fails the test and the workaround goes.
- A fixture guard proves only that a fixture has the shape its row test needs, so the row test cannot pass vacuously. It reads the fixture through the library that wrote or plans it, or asks the catalog server over its own REST API.
- An export scenario about the catalog's or the storage's state, such as that the catalog holds no table or that no data files remain, has no Exasol oracle. It may read the catalog's REST API or list the warehouse bucket.
- An export scenario about which partition a data file belongs to may read the table's manifests and data files through iceberg-rust in the test process (`data_file_partitions`), because Exasol shows no file's partition values. The expected values are the ones Apache Spark gave the rows of the same `rid` in a Spark fixture, never values the test computes.
- A row assertion compares against one of three oracles: the seeded source data, the same query without pushdown or on a single DataFusion node, or the key-first ordering of the same grouped query with the column positions transposed.
- A comparison with a native copy states whether the native query returns rows or an error, so a query that fails on both sides for a reason the case did not intend does not pass.
- Row deletes, such as positional deletes and deletion vectors, are proved by the absence of the deleted rows. How delete references reach the scan UDF is a wire contract that unit tests prove.
- A test that must prove a query reached the scan UDF asserts on the pushdown SQL, so a silent fallback to an unaccelerated wrapper fails instead of passing on correct rows. When a declined filter would return the same rows as a pushed one, the test also asserts the SQL, not the rows.
- A pushdown shape the adapter advertises is proved against a live Exasol, never inferred from the capability registry or from code.
- A pushed scalar function that takes or returns text has a case in the native comparisons of `e2e_local/empty_string.rs` for a NULL in each argument, and for an empty result when it returns text. Native Exasol is the oracle, never DataFusion's documented behavior.
- Partial aggregation shows as the `group_keys` entry in the scan spec and the wrapper's merge of the `PARTIAL_*` columns, with no `IPROC()` and no raw row scan. A `GROUP BY shard_key` fan-out is no evidence, because it appears only when the files span several shards.
- A regression test uses a discriminating fixture whose predicate matches a strict subset of the rows. A test that proves a predicate prunes nothing uses a multi-row-group file whose per-group statistics would falsely exclude a matching row.
- When it is uncertain whether a fixture reproduces a defect, the suite establishes it by observation and fails saying so.
- A test that depends on shard placement forces it through the shard count or `PARALLELISM_FACTOR`.
- A constant result is asserted by exact value. Only a moving clock value gets a tolerance. The expected value of a widened `float` column is the f32's exact double expansion, not the decimal literal that was written.
- A declared timestamp type is asserted in full, with the precision read from the live engine version through one shared, test-owned helper. A rendered-timestamp oracle casts to the type that helper returns.
- A type assertion that must hold on both Exasol versions matches by prefix. An exact assertion sits beside it and does not replace it.
- A timestamp-precision test asserts the declared spelling in the generated `EMITS` clause, bare `TIMESTAMP` at precision 3 and `TIMESTAMP(p)` otherwise, then the distinct value count the width admits. A wrong value under a query that raised no error marks an engine accept-and-clamp, not an SLC rejection.
- A type-coverage test compares the declared types in `SYS.EXA_ALL_COLUMNS` with an exact list, compares one `SELECT ID, <columns> ... ORDER BY ID` over the readable columns with exact values, reads each refused column alone, and shares its column values with the other suites.
- A test that proves vended credentials rules out the static path. Its CONNECTION carries no storage endpoint or keys, and the test asserts that, because CONNECTION values override vended ones. Where the CONNECTION must carry static keys, the test asserts that the catalog's answer vended a key pair.

### Regression guards

- A change that a feature spec declares behavior-preserving leaves every test assertion unchanged. The exceptions are the edits the change requires, such as import paths and call sites of a renamed item, and the one value the spec names as changing.
- No assertion is weakened, disabled, or deleted to make a test pass or to fit a visibility change. A dedicated test cleanup may delete a test when each scenario keeps its proof at one layer.
- A golden-SQL fixture (`dispatch_golden`) changes only with an intended change of the generated SQL.
- A test whose assertion a change makes false is deleted with its section banner and its test-only imports.
- Code that moves to another crate takes its tests along, with every test name and expected value. Tests of the code left behind stay with that code.
- A structural contract that no runtime test can observe is pinned by a compile-time test.

### Fixtures

- Iceberg fixtures write through `crates/lakehouse-e2e/tests/common/seed.rs`: one shared create-or-load path and one shared data-file writer that takes a file-name prefix, a partition value, and Parquet writer properties. A fixture that evolves its schema creates its own table. A fixture whose values iceberg-rust refuses writes its Parquet file directly. A fixture with nested columns builds its batch from the catalog-assigned schema, because the REST catalog reassigns nested field ids.
- Raw Parquet fixtures write through `crates/lakehouse-e2e/tests/common/raw_parquet.rs`, one file per object key, with no catalog table, snapshot, manifest, or field ids, on the store from `local_stack_s3_store()`. It deletes every object under a key prefix, and it deletes one object by key, because a prefix listing matches whole path segments and misses an object whose key equals the prefix.
- Fixture authoring is idempotent, because the SeaweedFS volume outlives a run. A persisted table whose schema differs from the authored one is dropped and rewritten.
- Each standalone fixture has its own namespace and virtual schema, so no other suite's enumeration sees it. A fixture that a test mutates also has its own base path, which the test empties before it writes the initial state. It asserts no exact skipped-table list before its first mutation, because SeaweedFS keeps an emptied directory as a listed prefix.
- A fixture whose test needs a failed enumeration sits under a base path that no passing test enumerates.
- A fixture-shape test reads the written file's own Parquet footer and asserts its physical encoding, so a read test cannot pass against a normalized fixture. Every Spark fixture below but `export_append`, `export_partition`, and `table_stats` has one.
- Suites that compare two credential arms seed both from one deterministic row shape. Equal rows prove both arms read correctly, not that they read the same bytes.
- Type-coverage tables sit beside a suite's other fixtures and use the virtual schema the suite already creates. Each holds the ids 1 to 3, with row 3 NULL in every column but `id`, and timestamps exact to the millisecond, so they read the same at every precision.
- Pruning fixture (`tests/common/pruning_fixture.rs`): the same rows in an Iceberg table, a Hive directory, a Delta table and a Parquet table in Unity Catalog under `unity.e2e_pruning`, and a native oracle table with a `FILE_LABEL` column naming each row's data file. The writers produce several row groups per file and several pages per row group, with a page index, and fixture-shape tests assert that, including that the Delta log's partition values match the files. The Delta log's statistics are derived from each file's footer, as a Delta writer derives them. One case table runs on all four copies, and the oracle declares each column with the type the virtual schema maps it to. Direct storage skips the cases on a typed partition column, which it declares a string.
- Apache Spark writes the Iceberg fixtures that iceberg-rust cannot author, through the one-shot `spark-iceberg-fixtures` Compose job against the shared REST catalog. `run_fixtures.sh` lists each script explicitly, so a new script needs its own entry. All scripts run in one `spark-sql` session to save startup time, with the INT96 script last because it switches the session's Parquet writer. The step fails, and never skips, when a service it needs is down. Each fixture's ground truth lives in the Rust harness, in lockstep with its SQL script.
- The Spark fixtures:
  - Positional deletes: merge-on-read tables at `file` and `partition` granularity. The partition table's deletes reference data files in several partitions. Spark writes them because iceberg-rust's transaction API cannot commit delete files.
  - `mor_dv`: a format-version-2 table upgraded to version 3, with a kept positional delete, a delete merged into a deletion vector, a replaced vector, a vector that spans several roaring containers, and two vectors in one Puffin file.
  - `unsupported_format`: a Parquet and an ORC data file over disjoint `id` ranges. No equality-delete fixture exists, because Spark writes none.
  - `int96_ts_far_future`: an INT96 `timestamp` holding `9999-12-31 23:59:59`, registered with `add_files`, the only route to INT96. The value lies outside the Arrow nanosecond range and inside both the Arrow microsecond range and Exasol's `TIMESTAMP` maximum.
  - `ident_part_absent` and `ident_part_types`: Hive-style files without the partition column, registered with `add_files` so only the manifest carries the value. They mix in native files, null partition values, a file whose stored values differ from its partition value, a partition-spec change, and an identity field on each primitive type.
  - `nested_name_map`: an imported file without field ids, then renames at every nesting level, including a member renamed before the import and an old name reused so that it contradicts a native file's embedded id.
  - `projection_by_id`: a hand-set name mapping that omits a column and a struct member the imported file holds, plus a column and a member dropped and re-added after a native file was written.
  - Type promotion: `int` to `long`, `float` to `double`, and `decimal(10,2)` to `decimal(20,2)`, with a data file from before the promotion and a later value outside the 32-bit range. The E2E seeder authors the `date` to `timestamp` and `timestamp_ns` tables through the REST catalog, because Apache Iceberg Java does not implement those promotions.
  - `export_append`: tables that the export appends to, of format versions 1 and 2 with a dropped partition field, plus a `float` column, a version 3 table, and a version 1 table whose dropped partition field stays `void` under its column's name, which it refuses. Its guard reads the catalog metadata, not a Parquet footer, because the test asserts table metadata and not file encoding. The append test resets each table's `main` branch to the Spark snapshot before it appends, because no test can rerun Spark.
  - `table_stats`: `stats_dim`, whose statistics Spark's `compute_table_stats` computed for every column, then, after a second write, for one column only, `stats_fact`, larger in bytes with statistics on its join key only and the lower count there, and `stats_none` without statistics. Its guard reads the `statistics` list of the catalog metadata, not a Parquet footer, because the tests assert table metadata.
  - `export_partition`: partitioned tables that the export appends to. `by_value` has one identity, `bucket`, or `truncate` field per column over `int`, `long`, `decimal`, `string`, `date`, `timestamp`, and `timestamptz` columns, `by_time` one `year`, `month`, `day`, or `hour` field per column, and `evolved` an identity field replaced by a `bucket` field after rows were written. Rows come in pairs that share every partition value, and they hold negative numbers, dates and timestamps before 1970, multibyte strings, values on width boundaries, and NULLs in every partition column and in one column at a time. Each bucket column holds a pair of another bucket than the pruning test's literal whose values straddle the literal, so only partition values exclude that file. Its guard reads the specs from the catalog and the partition values from the manifests. The tests reset each table's `main` branch to the Spark snapshot before they append.
- The Lakekeeper OPA bridge is vendored unedited from the Lakekeeper tag of the stack's Lakekeeper image (`scripts/opa/PROVENANCE.md`), and is configured only through the `opa` service's environment. The custom rules sit beside it in `scripts/opa/lakehouse/`.
- The OPA fixture is four tables of one row shape and the row-filtered table `filtered` in the namespace `opa`. `Denied_Mixed` is stored in mixed case while its policy rule is lower case, so only a lower-cased request is refused. Every refusal has one cause: a missing grant for `denied`, the column rule for `denied_column` and `Denied_Mixed`, whose users hold a grant, and the catalog rule for one user who holds table grants. The CONNECTION of these tests logs in as `lakehouse-reader-b`, which reads the namespace and manages no grant, and a guard asserts that. The generic-table case runs in the vended warehouse, which OPA knows as the Trino catalog `lakehouse_vended`. `scripts/opa/lakehouse/row_filters.rego` filters `filtered` per Trino user, and a test sets the probe user's filters by writing OPA's data document `lakehouse_e2e/probe_filters` before it queries.
- Delta fixtures are vendored from delta-kernel-rs and never mutated (`scripts/unity/fixtures/PROVENANCE.md`). `make unity-up` seeds them under `unity.delta_e2e`. A test that needs a controlled Delta layout writes its own table in `e2e_unity_test.rs` under its own Unity Catalog schema. The Unity Catalog registration lists every column a test selects, because an unregistered column is not selectable from Exasol.
- The Glue fixture set writes no data file for a table or partition that the listing skips.
- A forward-proxy test addresses local services by `*-via-proxy` names that only the proxy resolves, so a bypass fails on DNS, and it first asserts that the name does not resolve inside Exasol. Its scripts sit in their own adapter schema, `LHVS_PROXY`, so their `%env` lines reach no other test. Against real cloud hosts, the proof is the `CONNECT` line in the proxy's log.
- The proxy's URL filter (`scripts/proxy/filter`) injects catalog and storage faults by answering a matching request with HTTP 403. It sees only the URL, so requests that share a URL, such as a staged and a plain table creation, fail alike, and it resets the connection of a request whose body it did not read. A test that needs one table's `loadTable` to fail routes only its own adapter schema through the proxy, instead of corrupting the metadata file, which the REST fixture keeps retrying before it answers.

### Per-run cloud resources

- Azure: the harness creates one blob container per run, `lhrs-e2e-<sanitized-user>-<millis>`, a valid container name whatever `$USER` contains. The service principal creates it before any warehouse, because Lakekeeper creates no filesystem and validates access at warehouse creation.
- Azure: two Lakekeeper warehouses share the container, `<container>-static` with `sas-enabled` false and `<container>-vended` with it true. Each `key-prefix` equals its warehouse name, both use the account key, one helper creates both, and both seed through the shared seed configuration with no per-arm override. Direct-storage Parquet sits under `direct/`. The suite reads `sas-enabled` and `filesystem` back through the management API and does not trust its own request.
- Azure: both credential arms share one fixture and one test function. The vended arm is provisioned and asserted first, so a static-arm regression cannot mask the vended proof.
- Azure: a `Drop` guard deletes the container on a normal return and on panic, also inside an active Tokio runtime, and reports a delete failure during unwinding without a second panic. A name collision at create time fails the run. A container already absent at delete time counts as deleted.
- Glue: each run creates the database `lh_e2e_<run id>` and writes under `s3://<GLUE_FIXTURE_BUCKET>/lh_e2e/<run id>/`, where the run id is the sanitized user name plus the epoch milliseconds. Teardown on return or panic deletes both and names anything it leaks, without panicking. CI and a local run share the harness code.
- Lakekeeper: the harness gets a Keycloak token through the client-credentials grant, bootstraps once, and creates one warehouse per credential mode on SeaweedFS (`s3-compat`, path-style). The static warehouse disables STS and remote signing, and the vended warehouse enables STS. Two Keycloak principals hold opposite table grants in one warehouse. The OPA bridge authenticates to Lakekeeper as its own client and checks the grants of a Keycloak service account, the analyst, and of the ids that the OPA tests' `user_mapping` derives.
- Unity Catalog: the CONNECTION supplies the SeaweedFS endpoint and static credentials, because OSS Unity Catalog vends no endpoint. A second virtual schema with `use_vended_credentials` must return the same rows.
- A killed process skips every teardown above. The sweeps in § Ops reclaim what it leaves.

### Credentials in tests

- No credential value appears in test output, an assertion or panic message, or a log line. This covers account keys, client secrets, bearer tokens, storage keys, session tokens, SAS tokens, and external ids. Tests assert on the values they supplied.
- A failure in a credential-bearing helper names the endpoint and the HTTP status and never prints the response body.
- Cloud credentials reach a suite as environment variables: locally from the gitignored `test.env`, which the Azure and Glue Make targets load, and in CI from repository secrets and variables. The committed `test.env.example` names every variable with a placeholder and says which ones reach the CONNECTION under test.
- The Azure service principal drives the container lifecycle only. Scans and the seed writer see only the account name and key. The principal holds Storage Blob Data Contributor on a dedicated test-only account and nothing more.
- A test requests a vended payload from the catalog itself only when it asserts on it, because each request puts a live credential in the test process.

### Make targets and CI

- Every E2E Make target depends on `cross-udf-build`, so no suite runs against a stale `.so`. With `REBUILD_SO=0`, a missing or stale `.so` fails the target instead of rebuilding it.
- Each stack in § E2E suites has `<stack>-start`, `<stack>-wait`, `<stack>-up` for both, `<stack>-logs` for failure diagnostics, and `<stack>-down`, which removes its volumes. `scripts/e2e-stack.sh` holds their commands. No test target starts its stack.
- Every E2E CI job needs only `build-so`, so a draft pull request skips it. Every one runs the same steps through the Make targets: the shared setup starts its stack, which pulls the images of the services it starts, then installs Rust, restores the build cache, and downloads the `.so` with `REBUILD_SO=0` while Exasol boots. The job compiles the suite through its Make test target with `E2E_CARGO_FLAGS=--no-run`, waits for the stack, and runs the suite.
- The `e2e` job runs the local suite once per supported Exasol major version, each leg selecting its image through `EXASOL_IMAGE`. The leg on the newest docker-db version carries the required check name `E2E`, and `release` needs every leg. The catalog suites run on one Exasol version, because catalog integrations do not vary with the engine version.
- A further `e2e` leg, `E2E (Nano, arm64)`, runs the local suite on Exasol Nano on an arm64 runner with the aarch64 `.so`.
- `E2E (Azure)` and `E2E (Glue)` are neither required nor in `release`'s needs, so a cloud outage or a rotated key blocks no merge and no release. Both jobs run only when the repository variable `RUN_CLOUD_E2E` is `true`, and are skipped otherwise.
- The `arm64` job runs `cargo test --workspace`. Only the Nano leg runs an E2E suite on arm64 in CI.

### Exasol image flavors

- `exasol/docker-db` publishes amd64-only images, so every suite runs on one of two flavors. `docker-db` runs on x86_64 hosts. `nano` runs the multi-arch `exasol/nano` image, the default on arm64 hosts such as Apple Silicon.
- `EXASOL_FLAVOR` (`docker-db` or `nano`) selects the flavor. When it is unset, the Makefile and `scripts/e2e-stack.sh` derive it from `EXASOL_IMAGE`, else from the host architecture. The harness reads `EXASOL_FLAVOR`, else the running container's image.
- On `nano`, `scripts/e2e-stack.sh` applies `docker-compose.nano.yml` last, over every stack. It replaces docker-db's entrypoint, which points docker-db's `NameServers` setting at Docker's DNS through confd, and its healthcheck, because the Nano image holds no shell. Docker's DNS resolves the service names in both flavors, and `wait` probes the SQL port from a sidecar in the container's network namespace.
- Nano has no BucketFS HTTP endpoint. It serves each bucket from `/exa/bucketfs/bfsdefault/<bucket>/`, so the harness and `make install-slc bucketfs-upload-so` copy files in with `docker cp`, and unpack the SLC archive there.
- The harness installs the SLC tarball of the host architecture, because Docker runs the host's native image.
- A harness probe that needs a shell or `getent` inside the Exasol container runs on `nano` in a throwaway container that joins the Exasol container's network namespace.
- A test that needs a stub adapter writes it in Lua, which every Exasol image has built in.
- On `nano`, `docker-compose.nano.yml` starts Nano with `init slc install=python`, which installs Nano's packaged Python script language container at startup, so a test's Python UDF runs on both flavors.

## Ops

### Orphaned fixture sweeps

`.github/workflows/azure-orphan-sweep.yml` reclaims the Azure containers, and `.github/workflows/glue-orphan-sweep.yml` the Glue databases and S3 objects, that a killed E2E run leaves behind. In-process teardown is the first-line cleanup. The sweeps are the backstop, because a killed process skips teardown and Azure lifecycle rules never delete containers. Both follow one contract.

- Each workflow runs weekly on a cron and on `workflow_dispatch`.
- A sweep considers only resources the suites name: containers starting with `lhrs-e2e-`, databases starting with `lh_e2e_`, and objects under `lh_e2e/`. It never deletes anything else, so a shared account is safe.
- A resource is stale when the cloud's own timestamp (`last_modified`, `CreateTime`, `LastModified`) is more than 24 hours before the run start. A sweep never judges age by the name's millisecond suffix, so it never deletes a running suite's fixture.
- A scheduled run deletes every stale candidate. A manual run has a `dry_run` input that defaults to `true` and lists without deleting. The guard compares the input with the string `'true'`, because a dispatch boolean arrives as a string and the non-empty string `'false'` is truthy.
- A run with no stale candidate succeeds. An empty candidate list does not fail the step under `set -euo pipefail`.
- A missing variable or a failing cloud CLI call fails the run red, naming the variable and never its value. The workflows send no notification, so a red run is the signal.
- No secret appears in the run log. A secret reaches the CLI only through the masked environment.
- The Azure sweep authenticates with the service principal and never reads the account key, because it touches only the container control plane. A container already absent at delete time counts as deleted.
- The Glue sweep uses the AWS CLI and prints each deleted name and a final count.
