# Feature: EXPORT INTO SCRIPT Catalog and Storage Access

The export reaches the Iceberg REST catalog that the CONNECTION names and the table's storage, S3-compatible or Azure Data Lake Storage Gen2, with static or vended storage credentials. It refuses a CONNECTION or a table location it cannot write through before any data is written, and a storage error fails the writer that meets it.

## Background

* Statement and options: export/export-options § Background.
* Storage credentials are the CONNECTION's static storage credentials, S3 keys or an Azure `account_key` or `sas_token`, or, when the CONNECTION sets `"use_vended_credentials": true`, the credentials that the catalog vends for the table, S3 keys or an ADLS SAS. The CONNECTION fields and the choice among vended credentials are the virtual schema's: connection/connection-credentials-azure, storage-access/pushdown-planning-cloud-credentials-vended-storage.
* On a catalog that offers a credentials endpoint (Iceberg REST `loadCredentials`), the export renews vended credentials through it before they expire.
* The export writes onto S3-compatible storage or ADLS Gen2, through an Iceberg REST catalog that does not need AWS SigV4 signing.

## Scenarios

<!-- DELTA:REMOVED -->
### Scenario: A CONNECTION that sets permission_check is refused before any data is read

* *GIVEN* a source whose rows raise an error when they are read, and a CONNECTION whose payload sets a non-empty `permission_check`, with or without `user_mapping`
* *WHEN* a user exports the source through that CONNECTION, with or without `SINGLE_COMMIT`
* *THEN* the export SHALL fail before any source row is read, with an error that names the CONNECTION and `permission_check` and states that the export does not apply the permission check
* *AND* the export SHALL NOT create the table
* *AND* a CONNECTION that sets `user_mapping`, `opa_policy_uri`, `opa_row_filters_uri`, or `opa_trino_catalog` and no `permission_check`, or an empty one, SHALL export as it does without any of these fields
<!-- /DELTA:REMOVED -->
