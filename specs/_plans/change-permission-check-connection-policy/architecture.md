# Architecture Delta: change-permission-check-connection-policy
<!-- BASE: 75769736adbb835082bc764d932fd2fbd3fdc76e -->

<!-- DELTA:CHANGED -->
## Interfaces

- VS adapter protocol: Exasol calls the adapter entry point with request JSON of type `getCapabilities`, `createVirtualSchema`, `refresh`, `setProperties`, `dropVirtualSchema`, or `pushdown`; a pushdown answer is `{"type":"pushdown","sql":...}`; a getCapabilities answer is `{"type":"getCapabilities","capabilities":[...]}`
- VS properties: a closed set of names, the same under every `CATALOG_KIND`, that `vs-properties/property-name-validation` lists; `createVirtualSchema`, `refresh`, and `setProperties` fail with one error on any other name, on an invalid tuning value, or on an `EXCLUDED_CAPABILITIES` entry the adapter does not advertise, and `pushdown`, `getCapabilities`, and `dropVirtualSchema` check none of them
- CONNECTION object: the address is the catalog URI (empty allowed for `DIRECT_STORAGE`), and the password is a JSON object of catalog and storage credentials and the permission policy (`permission_check`, `user_mapping`); its field names are a closed set, the same under every `CATALOG_KIND`, that `connection/connection-credentials` lists, and the adapter and the export refuse any other name
- adapterNotes: Exasol persists `SKIPPED_TABLES` and `CATALOG_PREFIX` between CREATE and pushdown, up to 2,000,000 bytes
- table adapterNotes: each virtual table's identifier note is a JSON object string `{"name": <catalog identifier>}`, persisted in `EXA_ALL_VIRTUAL_TABLES.ADAPTER_NOTES` and returned in `involvedTables[].adapterNotes`
- column adapterNotes: each virtual column's note is a JSON object string `{"sourceType": <LogicalField>, "partition": <position>, "refused": <reason>}`, persisted in `EXA_ALL_VIRTUAL_COLUMNS.ADAPTER_NOTES` and returned in `involvedTables[].columns[].adapterNotes`, up to the measured per-column limit
- `LAKEHOUSE_SCAN(common VARCHAR, files VARCHAR)`: scalar UDF that handles one shard row, reads the JSON scan spec halves, and emits the columns that the dispatch SQL declares
- `LAKEHOUSE_DISTRIBUTE_FILES(files VARCHAR(2000000))`: Lua SET script that emits its input rows unchanged
- `LAKEHOUSE_VERSION()`: returns the `lakehouse-engine` crate version string
- `LAKEHOUSE_EXPORT(...)`: SET script with two roles. Exasol calls its export hook for `EXPORT ... INTO SCRIPT <schema>.LAKEHOUSE_EXPORT WITH CATALOG_CONNECTION = '<connection>' TABLE_NAME = '<namespace>.<table>' [WRITERS_PER_NODE = '<n>'] [SINGLE_COMMIT = 'true'|'false'] [ALLOW_HTTP = 'true'|'false'] [PARTITION_BY = '<fields>']`. The SELECT the hook returns calls it as the writer, `LAKEHOUSE_EXPORT(<writer spec>, <source columns>...)`, which returns its group's row count as `DECIMAL(18,0)`
- install.sh CLI: `install.sh --account-id <id> --database-id <id> --profile <p>` for SaaS, or `--dsn`, `--host`, `--target`, `--deployment`, `--bfs-*`, `--schema`, `--lakehouse-version`, `--slc-version`, `--arch`, `--skip-slc`
- Release asset: `lakehouse-engine.tar.gz` on GitHub releases, installed to BucketFS at `udf/liblakehouse_engine.so`
- Makefile: `cross-udf-build`, `test`, `test-e2e`, `test-e2e-lakekeeper`, `test-e2e-azure`, `test-e2e-glue`, `test-e2e-unity`, `<stack>-start`, `<stack>-wait`, `<stack>-up`, `<stack>-logs`, and `<stack>-down` for the E2E stacks `e2e`, `lakekeeper`, `azure`, `unity`, and `glue`, `install-slc`, `bench`
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
## External Dependencies

- Iceberg REST catalog (including Lakekeeper and Databricks-managed Iceberg): snapshot discovery and file list resolution for Iceberg tables | failure impact: no Iceberg query can be planned or executed
- Lakekeeper management API (`/management/v1/action/batch-check`): the permission check of a virtual schema whose CONNECTION payload sets `permission_check` to `LAKEKEEPER` | failure impact: every query of such a virtual schema is refused
- Unity Catalog REST API (`/api/2.1/unity-catalog`, including Databricks): table listing with each table's columns and properties (the source of its column notes), Delta log location, temporary table credentials, and, from its Delta Tables API (`/delta/v1`), a catalog-managed Delta table's ratified version and unpublished commits | failure impact: no Delta or Unity Parquet query can be planned or executed
- AWS Glue Data Catalog: table listing and routing, Iceberg metadata location, Hive Parquet partition lists, and the column statistics of the Hive Parquet tables a join reads | failure impact: no `GLUE` query can be planned or executed, and a failed column statistics call fails the join that asked
- Databricks (as Iceberg REST or Unity Catalog endpoint): access to Databricks-managed tables through either catalog kind | failure impact: Databricks queries fail on both routes, and non-Databricks catalogs are unaffected
- OAuth2 token endpoint: client-credentials grant for REST catalog and Unity Catalog authentication | failure impact: same as the catalog it authenticates being unavailable
- AWS STS: session credentials for a CONNECTION that names an IAM role (`aws_assume_role_arn`) | failure impact: every request through that CONNECTION fails, with no fallback to the static base key pair
- S3-compatible object storage: Parquet data files and table metadata files | failure impact: scans fail or stall, and this is a measured bottleneck risk
- Azure ADLS Gen2 (`abfss://`): Parquet data files and table metadata files for Azure-hosted tables, read by scans and written by exports | failure impact: scans of ADLS-hosted tables and exports into them fail
- Forward proxy, when a script's `%env` lines name one: every request to a host outside `NO_PROXY` | failure impact: every such request fails, with no direct fallback
- Exasol cluster, 8.29.x or later, and Rust SLC in BucketFS: UDF execution substrate | failure impact: no execution, and on an older Exasol every pushdown fails the strict type check
- GitHub releases (`exasol-labs/lakehouse-engine-rs`, `exasol-labs/language-container-rs`): engine and SLC assets for install.sh | failure impact: installation fails, and running deployments are unaffected
- exapump: BucketFS upload and SQL execution for install.sh | failure impact: installation fails
<!-- /DELTA:CHANGED -->
