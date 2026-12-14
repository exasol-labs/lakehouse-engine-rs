# Feature: CONNECTION Field Names

The field names of a CONNECTION password are a closed set, the same under every catalog kind. The adapter and the export refuse a password that holds any other name.

## Background

* `connection/connection-credentials` owns how each field is read and checked.
* The permission policy fields `permission_check` and `user_mapping` belong to `access-control/lakekeeper-permission-check`.

## Scenarios

### Scenario: A CONNECTION payload with an unknown field is refused

* *GIVEN* a CONNECTION whose JSON password holds a field name outside the known field names, such as `permision_check`, `user_maping`, or `Warehouse`, under any catalog kind
* *WHEN* the adapter handles a createVirtualSchema, refresh, setProperties, or pushdown request through that CONNECTION, or an `EXPORT ... INTO SCRIPT LAKEHOUSE_EXPORT` reads it
* *THEN* the request SHALL fail with one error that names the CONNECTION and each unknown field as `unknown field '<name>'`
* *AND* the adapter SHALL match field names exactly and case-sensitively, so `Warehouse` is unknown even though `warehouse` is known
* *AND* for each unknown field that is at most two single-character edits (insertion, deletion, or substitution) from a known field name, compared without regard to case, the error SHALL append `(did you mean '<known name>'?)` with the nearest known name, and on a tie the alphabetically first one, so `permision_check` suggests `permission_check` and `Warehouse` suggests `warehouse`
* *AND* the error MUST NOT contain the value of any field, because a misspelled field can hold a secret
* *AND* the field-name check SHALL run before every other check of the CONNECTION's fields and before any request to AWS STS, a catalog, or an object store, so a payload that misspells `warehouse` reports the misspelling and not a missing `warehouse`
* *AND* the scan UDF SHALL NOT run this check, because it reads the payload only to derive storage

### Scenario: Every field a CONNECTION reader reads is known under every catalog kind

* *GIVEN* a CONNECTION whose JSON password holds only field names from the known set, under any catalog kind
* *WHEN* the adapter or the export checks the field names
* *THEN* the known set SHALL be exactly these 22 names: `warehouse`, `endpoint`, `region`, `access_key`, `secret_key`, `session_token`, `path_style`, `use_sigv4`, `use_vended_credentials`, `token`, `client_id`, `client_secret`, `oauth2_server_uri`, `scope`, `account_name`, `account_key`, `sas_token`, `aws_assume_role_arn`, `aws_external_id`, `aws_sts_endpoint`, `permission_check`, and `user_mapping`
* *AND* the set SHALL NOT depend on the catalog kind or on the reader, so the field-name check passes, and each catalog kind's own field rules, such as the direct-storage kind's rejection of `warehouse`, decide whether the CONNECTION is accepted
