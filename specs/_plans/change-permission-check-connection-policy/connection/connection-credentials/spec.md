# Feature: Connection-Object Credential Source

Lets the Virtual Schema read its catalog address and object-storage credentials from a named Exasol CONNECTION object instead of plain VS properties. The CONNECTION selects the storage backend, whether catalog requests are AWS SigV4-signed, and whether the engine requests vended credentials at table-load time.

## Background

* The VS property `CATALOG_CONNECTION` names the CONNECTION, and the adapter resolves it with `ctx.connection(name)`. The resolved `address` is the catalog URI, and the resolved `password` is a JSON object string with the credential fields.
* Both adapter entry points (`createVirtualSchema`/`refreshVirtualSchema` and `pushdown`) resolve credentials through the same path.
* The resolved password never appears in any error message, returned SQL, or log line.
* `warehouse` is required under every catalog kind except `DIRECT_STORAGE`, which rejects it (`connection/connection-credentials-direct-storage`). `endpoint` stays optional.
* Catalog authentication and S3 storage credentials are independent: any combination is valid (`connection/connection-credentials-catalog-auth`). The SigV4 requirement is in `connection/connection-credentials-sigv4`.
* Under vending (`use_vended_credentials` true), storage credentials are ignored, not rejected. A CONNECTION can carry a static key pair and `region` for SigV4 catalog signing while vending its storage credentials.
* Under vending, `endpoint`, `region`, and `path_style` are read as addressing. `storage-access/pushdown-planning-cloud-credentials-vended-storage` owns the precedence between the CONNECTION and the catalog response.
* The Azure-and-S3 mixed-fields rejection applies under vending too, because a CONNECTION that supplies both sets declares two incompatible intents.
* A vended-only CONNECTION supplies no Azure field. `storage_block` returns an S3 backend with every field empty and the vended resolution never reads it. The table location's `abfss://` scheme selects the ADLS backend.
* `path_style` is optional: absent means unstated. `storage_block` resolves an unstated value to `false`, which addresses the bucket virtual-hosted as an AWS S3 client does.
* A resolved `path_style` of `false` discards a configured `endpoint`, because the object-store builder takes `endpoint` only when `path_style` is true. A non-vended CONNECTION with an `endpoint` and no stated `path_style` is therefore rejected.
* The storage-backend selection rule: Azure when `account_name` is present with exactly one of `account_key` and `sas_token`, S3 otherwise.

## Scenarios

<!-- DELTA:NEW -->
### Scenario: A CONNECTION payload with an unknown field is refused

* *GIVEN* a CONNECTION whose JSON password holds a field name outside the known field names, such as `permision_check`, `user_maping`, or `Warehouse`, under any catalog kind
* *WHEN* the adapter handles a createVirtualSchema, refresh, setProperties, or pushdown request through that CONNECTION, or an `EXPORT ... INTO SCRIPT LAKEHOUSE_EXPORT` reads it
* *THEN* the request SHALL fail with one error that names the CONNECTION and each unknown field as `unknown field '<name>'`
* *AND* the adapter SHALL match field names exactly and case-sensitively, so `Warehouse` is unknown even though `warehouse` is known
* *AND* for each unknown field that is at most two single-character edits (insertion, deletion, or substitution) from a known field name, compared without regard to case, the error SHALL append `(did you mean '<known name>'?)` with the nearest known name, and on a tie the alphabetically first one, so `permision_check` suggests `permission_check` and `Warehouse` suggests `warehouse`
* *AND* the error MUST NOT contain the value of any field, because a misspelled field can hold a secret
* *AND* the field-name check SHALL run before every other check of the CONNECTION's fields and before any request to AWS STS, a catalog, or an object store, so a payload that misspells `warehouse` reports the misspelling and not a missing `warehouse`
* *AND* the scan UDF SHALL NOT run this check, because it reads the payload only to derive storage
<!-- /DELTA:NEW -->

<!-- DELTA:NEW -->
### Scenario: Every field a CONNECTION reader reads is known under every catalog kind

* *GIVEN* a CONNECTION whose JSON password holds only field names from the known set, under any catalog kind
* *WHEN* the adapter or the export checks the field names
* *THEN* the known set SHALL be exactly these 22 names: `warehouse`, `endpoint`, `region`, `access_key`, `secret_key`, `session_token`, `path_style`, `use_sigv4`, `use_vended_credentials`, `token`, `client_id`, `client_secret`, `oauth2_server_uri`, `scope`, `account_name`, `account_key`, `sas_token`, `aws_assume_role_arn`, `aws_external_id`, `aws_sts_endpoint`, `permission_check`, and `user_mapping`
* *AND* the set SHALL NOT depend on the catalog kind or on the reader, so the field-name check passes, and each catalog kind's own field rules, such as the direct-storage kind's rejection of `warehouse`, decide whether the CONNECTION is accepted
<!-- /DELTA:NEW -->
