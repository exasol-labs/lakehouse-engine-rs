# Feature: Virtual Schema Property Value Validation

`CREATE VIRTUAL SCHEMA`, `ALTER VIRTUAL SCHEMA ... REFRESH`, and `ALTER VIRTUAL SCHEMA ... SET` reject a tuning property value the adapter cannot use, with one error that lists every invalid value together with every unknown name (#534). An absent property still takes its default. `vs-properties/property-name-validation` owns the list of known names and the name check.

## Background

* Exasol itself rejects an empty or `null` value in `CREATE VIRTUAL SCHEMA ... WITH` with `Value of property <NAME> must not be null or empty.`, and it sends `ALTER VIRTUAL SCHEMA ... SET <name> = ''` and `SET <name> = null` to the adapter as a JSON `null`.
* A request's effective properties are its own properties merged with the persisted ones, per the precedence `vs-adapter/refresh-and-set-properties` states for each request type.
* The value checks of `CATALOG_KIND`, `NAMESPACE`, `MERGE_SCHEMA`, `HIVE_PARTITIONING`, `EXCLUDED_CAPABILITIES`, and `SESSION_TIME_ZONE` belong to `catalog/catalog-kind-selection`, `vs-adapter/create-virtual-schema`, `direct-storage/direct-storage-properties`, `vs-properties/excluded-capabilities`, and `vs-properties/session-time-zone`.
* `createVirtualSchema`, `refresh`, and `setProperties` check the properties. `pushdown` and `getCapabilities` read a rejected value as absent and an unknown name as unset (`vs-properties/property-name-validation`).
* The effect of each tuning property belongs to `vs-properties/tuning-resolution`, `scan-runtime/scan-execution-threading`, `scan-runtime/scan-execution-connection-concurrency`, and `pushdown-joins/pushdown-planning-join`.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: A whole-number tuning value is checked against the range of its type

* *GIVEN* a `createVirtualSchema`, `refresh`, or `setProperties` request whose effective properties hold a whole-number tuning property with a non-empty value
* *WHEN* the adapter checks the value
* *THEN* the adapter SHALL accept only a whole number in the property's range: `PARALLELISM_FACTOR` and `METADATA_READ_CONCURRENCY` from 1 to 255; `DATAFUSION_THREADS_PER_UDF`, `DATAFUSION_TARGET_PARTITIONS`, and `S3_MAX_CONNECTIONS` from 1 to 65535; `INSTANCE_OVERHEAD_MB` from 0 to 65535; `DATAFUSION_BATCH_SIZE` from 1 to 4294967295; `FILE_CHUNK_SIZE` from 1024 to 1500000; and `JOIN_BROADCAST_MAX_BYTES` from 1 to 18446744073709551615
* *AND* the adapter SHALL reject every other value with the expectation `a whole number from <minimum> to <maximum>`, so `DATAFUSION_THREADS_PER_UDF = '100000'` fails with `expected a whole number from 1 to 65535`
* *AND* a value too large for the range, however many digits it has, SHALL fail with that same expectation
* *AND* `S3_MAX_CONNECTIONS = 'AUTO'` and `S3_MAX_CONNECTIONS = '0'` SHALL fail, because only an absent property selects the derived budget of `scan-runtime/scan-execution-connection-concurrency`
<!-- /DELTA:CHANGED -->
