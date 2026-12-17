# Feature: Catalog Kind Rules

Each catalog kind applies its own CONNECTION validation, and pushdown plans a Unity Catalog or Glue table by the format its catalog reports for it.

## Background

* `catalog/catalog-kind-selection` resolves the catalog kind from the `CATALOG_KIND` property.
* Unity Catalog and Glue report a format for each table. A pushdown plans the table by that format, not by the catalog kind alone.

## Scenarios

### Scenario: Unity Catalog validation does not require a warehouse and rejects SigV4

* *GIVEN* a createVirtualSchema request resolving `CatalogKind::UnityCatalogNative` whose CONNECTION JSON password omits `warehouse`
* *WHEN* the adapter resolves and validates the connection under the Unity Catalog kind
* *THEN* the adapter SHALL accept the connection without reporting `warehouse` as a missing field, because a Unity Catalog is addressed by `catalog.schema.table` rather than by an Iceberg warehouse identifier
* *AND* the adapter SHALL reject a Unity Catalog CONNECTION that sets `use_sigv4` to true with an error stating that AWS SigV4 signing is not a Unity Catalog authentication mode, because the native Unity Catalog API authenticates with a bearer token or Databricks OAuth rather than a signed AWS request
* *AND* the error message MUST NOT contain any supplied credential value

### Scenario: A pushdown request under the Unity Catalog kind is planned as a Delta scan

* *GIVEN* a pushdown request whose virtual schema was created with `CATALOG_KIND` set to `UNITY_CATALOG`, over a seeded Delta table
* *WHEN* the adapter handles the pushdown request
* *THEN* the adapter SHALL plan the table that Unity Catalog returns as a Delta scan, and SHALL return a scan-driving SQL response, SUPERSEDING the recorded refusal that Unity Catalog scan execution is not yet supported
* *AND* the adapter MUST NOT send an Iceberg REST request for the table, because a Unity Catalog Delta table has no Iceberg metadata to plan from
* *AND* a pushdown request whose Delta table cannot be planned SHALL fail with the plan-time error that names why the table cannot be planned, rather than a refusal of the catalog kind, so an unreadable table and an unsupported catalog kind are distinguishable
* *AND* no error message on any of these paths SHALL contain a credential value

### Scenario: Glue validation implies SigV4 and rejects catalog-auth and vending fields

* *GIVEN* CONNECTIONs under the Glue kind: one supplying only `region`, `access_key`, and `secret_key`, one that also supplies `warehouse`, one setting `use_sigv4` to false, one setting `use_vended_credentials` to true, one supplying `token`, `client_id`, `client_secret`, `oauth2_server_uri`, or `scope`, and one omitting `secret_key`
* *WHEN* the adapter validates each connection
* *THEN* the adapter SHALL accept the first two, treating SigV4 signing as enabled and `warehouse` as the optional Glue `CatalogId`
* *AND* the adapter SHALL reject `use_sigv4` false with an error stating that the Glue kind always signs with AWS SigV4
* *AND* the adapter SHALL reject `use_vended_credentials` true with an error stating that the Glue kind has no native credential vending
* *AND* the adapter SHALL reject every supplied token or OAuth2 field with one error naming each supplied field
* *AND* the SigV4 required-fields rule of `connection/connection-credentials-sigv4` SHALL apply, so the error names the missing `secret_key`, and a standard `https://glue.<region>.amazonaws.com` address supplies the signing region
* *AND* `region`, `access_key`, `secret_key`, `session_token`, `endpoint`, and `path_style` SHALL keep their meaning, so the same keys sign the Glue and the S3 requests, unless the CONNECTION names a role, in which case the role's session replaces those keys for both, per `connection/connection-credentials-assume-role-session-use`
* *AND* no error message SHALL contain a credential value

### Scenario: A Unity Catalog or Glue table is planned by the format its catalog reports

* *GIVEN* a pushdown request over a table of a Unity Catalog or Glue virtual schema, or over a generic table of a Lakekeeper virtual schema
* *WHEN* the adapter loads the table
* *THEN* the format that the catalog's table answer reports SHALL select the plan: under Unity Catalog, the Delta tag plans a Delta scan and the Parquet tag plans the Unity Parquet scan of `unity-catalog/unity-parquet-table-planning`; under Glue, the Iceberg tag plans an Iceberg scan from the table's metadata file and the Parquet tag plans the Hive Parquet scan of `glue/glue-table-planning`; under Lakekeeper, a generic table's Delta tag plans a Delta scan and its Parquet tag plans the directory scan of `direct-storage/direct-storage-table-planning`, and an Iceberg table plans as under Iceberg REST

### Scenario: A Unity Catalog table whose pushdown lookup reports the Iceberg format is refused

* *GIVEN* a pushdown request over a table of a Unity Catalog virtual schema whose table answer reports the Iceberg format, even when `createVirtualSchema` listed the table under a format the kind plans
* *WHEN* the adapter loads the table
* *THEN* the adapter SHALL fail the request with an error naming the table and the reported format, before it requests a vended credential or reads any storage object
* *AND* the adapter MUST NOT plan the table as Delta or Parquet, because a table planned as another format surfaces a missing log or a wrong schema instead of the format refusal
