# Feature: Virtual Schema Property Name Validation

`CREATE VIRTUAL SCHEMA`, `ALTER VIRTUAL SCHEMA ... REFRESH`, and `ALTER VIRTUAL SCHEMA ... SET` reject a property name the adapter does not read, with one error that names every such property (#534). This feature owns the complete list of virtual schema property names. `vs-properties/property-value-validation` owns the checks of tuning values and the request lifecycle around both checks.

## Background

* Exasol passes each property name of `CREATE VIRTUAL SCHEMA ... WITH` and `ALTER VIRTUAL SCHEMA ... SET` to the adapter without checking it, so only the adapter can reject an unknown name.
* A request's effective properties are its own properties merged with the persisted ones, per the precedence `vs-adapter/refresh-and-set-properties` states for each request type.
* The required-property checks of `CATALOG_CONNECTION` and `NAMESPACE` belong to `vs-adapter/create-virtual-schema` and `direct-storage/direct-storage-properties`, and run after the name check.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: Every property the adapter reads is known under every catalog kind

* *GIVEN* a `createVirtualSchema` request under any `CATALOG_KIND`
* *WHEN* the adapter checks the property names
* *THEN* the adapter SHALL accept exactly these 22 names: `CATALOG_KIND`, `CATALOG_CONNECTION`, `NAMESPACE`, `ALLOW_HTTP`, `PARALLELISM_FACTOR`, `DATAFUSION_THREADING_MODE`, `DATAFUSION_TARGET_PARTITIONS`, `DATAFUSION_THREADS_PER_UDF`, `DATAFUSION_BATCH_SIZE`, `MEMORY_POOL_FRACTION`, `INSTANCE_OVERHEAD_MB`, `JOIN_BROADCAST_MAX_BYTES`, `S3_MAX_CONNECTIONS`, `METADATA_READ_CONCURRENCY`, `MERGE_SCHEMA`, `HIVE_PARTITIONING`, `BINARY_AS_STRING`, `TABLE_INCLUDE`, `TABLE_EXCLUDE`, `EXCLUDED_CAPABILITIES`, `SESSION_TIME_ZONE`, and `GENERIC_TABLES`
* *AND* the set SHALL NOT depend on the catalog kind, so `MERGE_SCHEMA` and `HIVE_PARTITIONING` under the Iceberg REST kind are accepted, and affect only the Parquet generic tables of `vs-adapter/lakekeeper-generic-tables`
* *AND* `GENERIC_TABLES = 'TRUE'` under a catalog kind other than Iceberg REST SHALL pass this name check and fail the kind check of `vs-adapter/lakekeeper-generic-tables`
<!-- /DELTA:CHANGED -->
