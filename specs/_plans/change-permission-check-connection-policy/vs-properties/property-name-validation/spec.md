# Feature: Virtual Schema Property Name Validation

`CREATE VIRTUAL SCHEMA`, `ALTER VIRTUAL SCHEMA ... REFRESH`, and `ALTER VIRTUAL SCHEMA ... SET` reject a property name the adapter does not read, with one error that names every such property (#534). This feature owns the complete list of virtual schema property names. `vs-properties/property-value-validation` owns the checks of tuning values and the request lifecycle around both checks.

## Background

* Exasol passes each property name of `CREATE VIRTUAL SCHEMA ... WITH` and `ALTER VIRTUAL SCHEMA ... SET` to the adapter without checking it, so only the adapter can reject an unknown name.
* A request's effective properties are its own properties merged with the persisted ones, per the precedence `vs-adapter/refresh-and-set-properties` states for each request type.
* The required-property checks of `CATALOG_CONNECTION` and `NAMESPACE` belong to `vs-adapter/create-virtual-schema` and `direct-storage/direct-storage-properties`, and run after the name check.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: The error suggests the nearest known name for a close misspelling

* *GIVEN* a request that fails because of an unknown property name
* *WHEN* the adapter builds the error
* *THEN* for each unknown name that is at most two single-character edits (insertion, deletion, or substitution) from a known name, compared without regard to case, the error SHALL append `(did you mean '<known name>'?)` with the nearest known name, and on a tie the alphabetically first one
* *AND* the error SHALL append no suggestion for an unknown name more than two edits from every known name, so `MADE_UP_PROPERTY` gets none
* *AND* `NAMESPCE` SHALL suggest `NAMESPACE`, `PARALLELISM_FACTR` SHALL suggest `PARALLELISM_FACTOR`, `SESSION_TIME_ZON` SHALL suggest `SESSION_TIME_ZONE`, and `"Namespace"` SHALL suggest `NAMESPACE`
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: Every property the adapter reads is known under every catalog kind

* *GIVEN* a `createVirtualSchema` request under any `CATALOG_KIND`
* *WHEN* the adapter checks the property names
* *THEN* the adapter SHALL accept exactly these 21 names: `CATALOG_KIND`, `CATALOG_CONNECTION`, `NAMESPACE`, `ALLOW_HTTP`, `PARALLELISM_FACTOR`, `DATAFUSION_THREADING_MODE`, `DATAFUSION_TARGET_PARTITIONS`, `DATAFUSION_THREADS_PER_UDF`, `DATAFUSION_BATCH_SIZE`, `MEMORY_POOL_FRACTION`, `INSTANCE_OVERHEAD_MB`, `JOIN_BROADCAST_MAX_BYTES`, `S3_MAX_CONNECTIONS`, `METADATA_READ_CONCURRENCY`, `MERGE_SCHEMA`, `HIVE_PARTITIONING`, `BINARY_AS_STRING`, `TABLE_INCLUDE`, `TABLE_EXCLUDE`, `EXCLUDED_CAPABILITIES`, and `SESSION_TIME_ZONE`
* *AND* the set SHALL NOT depend on the catalog kind, so `MERGE_SCHEMA` and `HIVE_PARTITIONING` under the Iceberg REST kind are accepted and have no effect
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: Pushdown and drop never validate properties

* *GIVEN* a virtual schema whose persisted properties hold an unknown name or an invalid tuning value
* *WHEN* a user queries one of its virtual tables, or drops it
* *THEN* the `pushdown` request SHALL ignore the unknown name, plan with the default of the invalid tuning value, and the query SHALL return the table's rows
* *AND* `DROP VIRTUAL SCHEMA ... CASCADE` SHALL succeed
* *AND* the adapter MUST NOT run this feature's name check or tuning-value check on a `pushdown`, `getCapabilities`, or `dropVirtualSchema` request, and the value checks that `vs-adapter/catalog-kind-selection` and `direct-storage/direct-storage-properties` run on pushdown stay unchanged
<!-- /DELTA:CHANGED -->
