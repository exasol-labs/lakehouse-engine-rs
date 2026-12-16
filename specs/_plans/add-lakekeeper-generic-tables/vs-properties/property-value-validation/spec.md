# Feature: Virtual Schema Property Value Validation

`CREATE VIRTUAL SCHEMA`, `ALTER VIRTUAL SCHEMA ... REFRESH`, and `ALTER VIRTUAL SCHEMA ... SET` reject a tuning property value the adapter cannot use, with one error that lists every invalid value together with every unknown name (#534). An absent property still takes its default. `vs-properties/property-name-validation` owns the list of known names and the name check.

## Background

* Exasol itself rejects an empty or `null` value in `CREATE VIRTUAL SCHEMA ... WITH` with `Value of property <NAME> must not be null or empty.`, and it sends `ALTER VIRTUAL SCHEMA ... SET <name> = ''` and `SET <name> = null` to the adapter as a JSON `null`.
* A request's effective properties are its own properties merged with the persisted ones, per the precedence `vs-adapter/refresh-and-set-properties` states for each request type.
* The value checks of `CATALOG_KIND`, `NAMESPACE`, `MERGE_SCHEMA`, `HIVE_PARTITIONING`, `EXCLUDED_CAPABILITIES`, and `SESSION_TIME_ZONE` belong to `vs-adapter/catalog-kind-selection`, `vs-adapter/create-virtual-schema`, `direct-storage/direct-storage-properties`, `vs-properties/excluded-capabilities`, and `vs-properties/session-time-zone`.
* `createVirtualSchema`, `refresh`, and `setProperties` check the properties. `pushdown` and `getCapabilities` read a rejected value as absent and an unknown name as unset (`vs-properties/property-name-validation`).
* The effect of each tuning property belongs to `vs-properties/tuning-resolution`, `scan-runtime/scan-execution-threading`, `scan-runtime/scan-execution-connection-concurrency`, and `pushdown-joins/pushdown-planning-join`.

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: An invalid tuning value fails the statement and names the accepted values

* *GIVEN* a `createVirtualSchema`, `refresh`, or `setProperties` request whose effective properties hold a tuning property with a non-empty value
* *WHEN* the adapter checks the value
* *THEN* the adapter SHALL fail the request for each rejected value with an error entry `invalid value '<value>' for '<name>': expected <accepted values>`
* *AND* the entry SHALL echo at most the first 100 characters of the value, followed by `…` when the value is longer, and SHALL double each `'` in the echoed text, so a long value or a value with a quote keeps the error readable
* *AND* the adapter SHALL reject a `MEMORY_POOL_FRACTION` value that is not a number greater than 0 and at most 1, expecting `a number greater than 0 and at most 1`, so `60` and `0` fail and `1` passes
* *AND* the adapter SHALL reject a `DATAFUSION_THREADING_MODE` value other than `AUTO` or `FIXED`, expecting `AUTO or FIXED`, and an `ALLOW_HTTP`, `BINARY_AS_STRING`, or `GENERIC_TABLES` value other than `TRUE` or `FALSE`, expecting `TRUE or FALSE`, each compared without regard to case
<!-- /DELTA:CHANGED -->
