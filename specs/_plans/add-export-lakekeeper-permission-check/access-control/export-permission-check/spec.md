# Feature: Export Permission Check

`EXPORT ... INTO SCRIPT <schema>.LAKEHOUSE_EXPORT` refuses to write into a target that the exporting Exasol user holds no Lakekeeper right on. The check applies when the CONNECTION payload sets `permission_check` to `LAKEKEEPER`. The export maps the exporting user to a Lakekeeper principal and asks Lakekeeper before it reads any source row, and each writer asks again before it writes.

## Background

* Statement and options: export/export-options § Background.
* `access-control/lakekeeper-permission-check` § Background states the permission fields and how `user_mapping` maps a user to a principal. The check is on when `permission_check` is `LAKEKEEPER`, in any letter case.
* The exporting user is the Exasol user who runs the statement.
* The rights are Lakekeeper actions: `commit` on a table, `create_table` on a namespace, and `create_namespace` on a namespace or on the warehouse.

## Scenarios

### Scenario: An export asks Lakekeeper for the one right its target needs

* *GIVEN* a CONNECTION with the check on, whose identity holds `manage_grants` on the warehouse
* *AND* an exporting user whose mapped principal holds exactly the right the target needs
* *WHEN* the user exports 1,000 rows, with or without `SINGLE_COMMIT = 'true'`
* *THEN* for a table that exists, the export SHALL ask for `commit` on the table
* *AND* for a missing table in an existing namespace, the export SHALL ask for `create_table` on that namespace
* *AND* for a namespace with a missing level, the export SHALL ask for `create_namespace` on the deepest level that exists, or on the warehouse when the top level is missing
* *AND* each export SHALL succeed with a row count of 1,000, and the table SHALL hold the rows

### Scenario: A denied export writes nothing and names the missing right

* *GIVEN* a CONNECTION with the check on, and a source whose rows raise an error when they are read
* *WHEN* a user whose mapped principal lacks the right on the target exports the source into an existing table, a missing table, or a missing namespace, or does so after that right was revoked
* *THEN* the export SHALL fail before any source row is read
* *AND* the error SHALL name the Exasol user, the principal, the target table, namespace, or warehouse, and the denied action, and SHALL state that only a Lakekeeper grant to that principal authorizes the user
* *AND* the export SHALL create no namespace and no table, and SHALL add no snapshot
* *AND* an export of a source with no rows SHALL be refused in the same way

### Scenario: A table that an export creates gives the exporting user no right on it

* *GIVEN* a CONNECTION with the check on, and a user whose mapped principal holds only the `create` grant on a namespace
* *WHEN* the user exports into a new table of that namespace, and then exports into the same table again
* *THEN* the first export SHALL succeed
* *AND* the second export SHALL be refused for the missing right `commit` on the table
* *AND* after an administrator grants the principal `modify` on the table, the same export SHALL append its rows

### Scenario: A right revoked after the statement started refuses the writers

* *GIVEN* a CONNECTION with the check on, a user whose mapped principal may create a namespace, and a source that returns its first row only after some seconds
* *WHEN* the user exports the source into a missing namespace, and the principal's right is revoked after the export created the namespace and before the source returns its first row
* *THEN* the export SHALL fail with an error that names the principal, the namespace, and `create_table`
* *AND* the export SHALL NOT create the table

### Scenario: A direct call of the writer cannot skip the check

* *GIVEN* a CONNECTION with the check on, a table that an earlier export created, and a user who holds the export privileges and whose mapped principal may create tables in the table's namespace but may not `commit` to the table
* *WHEN* the user calls `LAKEHOUSE_EXPORT` in a `SELECT` with a writer spec that no export generated for this user, such as one that carries the table's `lakehouse.export-id` and no signature, or a made-up one
* *THEN* the call SHALL fail with an error that names the CONNECTION and states that the writer accepts only a writer spec that an `EXPORT` statement of the same user generated through the CONNECTION as it is now
* *AND* the table SHALL gain no snapshot

### Scenario: A writer spec's signature covers the user, the CONNECTION, and every field

* *GIVEN* a writer spec that the export signed for one user through a CONNECTION with the check on
* *WHEN* the writer verifies it for another user, under another CONNECTION password, or after any field of the spec changed
* *THEN* the writer SHALL refuse the spec
* *AND* the unchanged spec SHALL be accepted for the same user and CONNECTION password
* *AND* the signature SHALL reveal no value of the CONNECTION

### Scenario: A failed check refuses the export and names the cause

* *GIVEN* a CONNECTION with the check on, whose identity holds `manage_grants` on one namespace and not on the warehouse, and a source whose rows raise an error when they are read
* *WHEN* a user exports the source into a namespace whose top level is missing
* *THEN* the export SHALL fail before any source row is read, with an error that names the batch-check URL, HTTP status 403, and `CannotInspectPermissions`, and states that the CONNECTION's identity needs a grant on the warehouse that includes `can_read_assignments`, such as `manage_grants`
* *AND* the export SHALL NOT create the namespace
* *AND* an answer that the export cannot read SHALL refuse the export, and MUST NOT count as allowed
* *AND* no error SHALL contain a credential of the CONNECTION or a bearer token

### Scenario: manage_grants on a namespace is enough for exports into it

* *GIVEN* a CONNECTION with the check on, whose identity holds `manage_grants` on one namespace and not on the warehouse, and may create tables in that namespace
* *AND* an exporting user whose mapped principal holds the `create` and `modify` grants on that namespace
* *WHEN* the user exports 1,000 rows into a new table of the namespace, and then exports them into the same table again
* *THEN* both exports SHALL succeed, and the table SHALL hold every row twice

### Scenario: The export refuses the permission fields that the virtual schema refuses

* *GIVEN* a CONNECTION payload with a permission field that `CREATE VIRTUAL SCHEMA` refuses before it contacts the catalog: a field that is not a JSON string, such as `"user_mapping": 42` with or without `permission_check`, an unrecognized `permission_check`, an absent `user_mapping` or one that does not compile under `LAKEKEEPER`, a catalog URI that does not end in `/catalog` under `LAKEKEEPER`, or an absent `opa_policy_uri` under `OPA_TRINO`
* *WHEN* a user exports a source whose rows raise an error when they are read through that CONNECTION
* *THEN* the export SHALL fail before any source row is read and before it contacts the catalog, with the error `CREATE VIRTUAL SCHEMA` gives for that CONNECTION
* *AND* a CONNECTION that sets `user_mapping`, `opa_policy_uri`, `opa_row_filters_uri`, or `opa_trino_catalog` to a string and no `permission_check`, or an empty one, SHALL export as it does without any of these fields

### Scenario: An exporting user that user_mapping cannot map is refused before any request

* *GIVEN* a CONNECTION with the check on, which names an AWS IAM role whose STS endpoint is unreachable, and a `user_mapping` that renders an empty id for the exporting user
* *WHEN* the user exports a source whose rows raise an error when they are read
* *THEN* the export SHALL fail before any source row is read, without contacting AWS STS, the catalog, or the management API
* *AND* the error SHALL name the user and state why `user_mapping` cannot map it

### Scenario: A CONNECTION with permission_check OPA_TRINO is refused

* *GIVEN* a CONNECTION whose payload sets `permission_check` to `OPA_TRINO` with valid OPA fields, and a source whose rows raise an error when they are read
* *WHEN* a user exports the source through it, with or without `SINGLE_COMMIT = 'true'`
* *THEN* the export SHALL fail before any source row is read and before it contacts the catalog or OPA, with an error that names the CONNECTION and `OPA_TRINO` and states that the export applies only the `LAKEKEEPER` permission check
* *AND* the export SHALL NOT create the table
