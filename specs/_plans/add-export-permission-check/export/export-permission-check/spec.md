# Feature: EXPORT INTO SCRIPT Permission Check

The export writes a table only when the exporting Exasol user may. When the CONNECTION payload sets `permission_check` to `LAKEKEEPER`, the export maps the exporting user to a Lakekeeper principal with the payload's `user_mapping` template and asks Lakekeeper whether that principal may append to the table, create it, or create its namespace. One CONNECTION therefore serves both a checked virtual schema and its exports.

## Background

* Statement and options: export/export-options § Background. The fields `permission_check` and `user_mapping`, and the template rules: access-control/lakekeeper-permission-check § Background.
* The exporting user is the current user as Exasol reports it. The export itself runs as the CONNECTION's catalog identity, which owns each table and namespace the export creates.
* Lakekeeper grants the action `commit` on a table through `modify`, and `create_table` and `create_namespace` through `create`. A grant on a warehouse or a namespace also holds for everything inside it, and `create` does not include `modify`.
* To check another identity, the CONNECTION's identity needs a Lakekeeper grant that includes `can_read_assignments` on the checked object, for example `manage_grants`.

## Scenarios

### Scenario: An export into an existing table needs commit on that table

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER`, an existing table, and three Exasol users that hold the export privileges: one whose mapped principal holds `modify` on the table, one whose principal holds `modify` on another table and `select` on this one, and one whose principal Lakekeeper has never seen
* *WHEN* each user runs the same export into the table, with or without `SINGLE_COMMIT`
* *THEN* the export of the user with `modify` SHALL append the source rows
* *AND* each other user SHALL receive the refusal of "A refused export writes nothing and names the user, the target, and the missing action" for the action `commit` on the table

### Scenario: An export into a new table needs create_table on its namespace

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER`, an existing namespace, and a user whose mapped principal holds `create` on that namespace and no other grant
* *WHEN* the user exports into a table that does not exist, with several writers or with `SINGLE_COMMIT = 'true'`
* *THEN* the export SHALL create the table and write every source row
* *AND* a second export of the same user into that table SHALL be refused for the action `commit`, because `create` on the namespace does not include `modify`
* *AND* a user whose principal holds only `modify` on the namespace SHALL be refused for the action `create_table` on the namespace

### Scenario: An export that creates a namespace needs create_namespace on the nearest existing parent

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER`, and an existing namespace `a`
* *WHEN* a user whose mapped principal holds `create` on `a` and no other grant exports into `a.b.c.t`, whose levels `a.b` and `a.b.c` do not exist
* *THEN* the export SHALL create both levels and the table
* *AND* the same user's export into `x.t`, where no level of `x` exists, SHALL be refused for the action `create_namespace` on the warehouse
* *AND* a user whose principal holds `create` on the warehouse SHALL export into `x.t`

### Scenario: A refused export writes nothing and names the user, the target, and the missing action

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER`, and a source whose rows raise an error when they are read, or a source with no rows
* *WHEN* a user whose mapped principal lacks the action that the export needs exports the source
* *THEN* the export SHALL fail before any source row is read
* *AND* the error SHALL name the Exasol user, the principal, the missing action, and its target, which is the table, the namespace, or the warehouse, and MUST NOT contain a credential
* *AND* the export SHALL create no namespace and no table, and SHALL add no snapshot to an existing table
* *AND* the check SHALL name the user who runs the `EXPORT`, also when the source is a view that belongs to a user with the grant

### Scenario: A direct call with a writer spec that no export generated is refused

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER`, and a user that holds the export privileges and whose mapped principal holds `create` on a namespace and `modify` on no table
* *WHEN* the user calls `LAKEHOUSE_EXPORT` in a `SELECT` with a writer spec of its own, which appends to a table or creates one, in parallel or as a single commit, carries the `lakehouse.export-id` of an existing table or an ID of its own, and has no signature or a made-up one
* *THEN* the call SHALL fail with an error that states that the export did not generate the writer spec for this user and CONNECTION
* *AND* the call SHALL create no table and add no snapshot, and SHALL send no request to AWS STS, the catalog, or the management API
* *AND* a writer spec that an export generated SHALL be refused in the same way when any part of it is changed, when another user runs it, or when the CONNECTION's password has changed since

### Scenario: Every writer asks Lakekeeper before it opens the table

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER`, and a user whose mapped principal holds the grant that an export needs
* *WHEN* the grant is revoked after the export passed its check and before a writer receives its first row
* *THEN* that writer SHALL fail with the refusal that a new export into the same target gets, and SHALL add no snapshot
* *AND* the user's next export into that target SHALL be refused before any source row is read

### Scenario: A user that user_mapping cannot map is refused before any request

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER` and a `user_mapping` that compiles
* *WHEN* a user whom the template maps to no valid principal, such as one whose mapped id is empty, exports a source or calls the writer directly
* *THEN* the export SHALL fail before any source row is read, without contacting AWS STS, the catalog, or the management API
* *AND* the error SHALL name the user and state why `user_mapping` cannot map it

### Scenario: A check that Lakekeeper does not answer refuses the export

* *GIVEN* a CONNECTION with `permission_check` set to `LAKEKEEPER`
* *WHEN* a user exports, and the batch-check cannot be sent, answers a non-2xx status, or answers a body that is not a batch-check answer
* *THEN* the export SHALL fail before any source row is read, and SHALL create no namespace and no table
* *AND* the error SHALL name the batch-check URL, the HTTP status, if any, and the redacted answer body, if any
* *AND* for a 403 `CannotInspectPermissions` the error SHALL state that the CONNECTION's identity needs a grant that includes `can_read_assignments` on the checked object, such as `manage_grants` on the warehouse
* *AND* an identity that holds `manage_grants` on one namespace only SHALL receive that 403 for an export that creates a top-level namespace, and SHALL export into that one namespace

### Scenario: The export refuses the permission fields that the adapter refuses

* *GIVEN* CONNECTION payloads with one defect each: a `permission_check` that is neither `LAKEKEEPER` nor `OPA_TRINO`; a `permission_check`, `user_mapping`, `opa_policy_uri`, `opa_row_filters_uri`, or `opa_trino_catalog` that is not a JSON string, also when `permission_check` is absent; `LAKEKEEPER` without a `user_mapping`, or with one that does not compile; `OPA_TRINO` without a valid `opa_policy_uri`; or `LAKEKEEPER` with a catalog URI that does not end in `/catalog`
* *WHEN* a user exports a source whose rows raise an error when they are read through that CONNECTION
* *THEN* the export SHALL fail before any source row is read and before any catalog request, with the error that `CREATE VIRTUAL SCHEMA` gives for that CONNECTION
* *AND* a CONNECTION that sets `user_mapping`, `opa_policy_uri`, `opa_row_filters_uri`, or `opa_trino_catalog` to a string and no `permission_check`, or an empty one, SHALL export without any check, also on a catalog that has no Lakekeeper management API

### Scenario: An export through an OPA_TRINO CONNECTION is refused

* *GIVEN* a CONNECTION whose payload sets `permission_check` to `OPA_TRINO` with valid fields, and a source whose rows raise an error when they are read
* *WHEN* a user exports the source, with or without `SINGLE_COMMIT`, or calls the writer directly
* *THEN* the export SHALL fail before any source row is read, with an error that names the CONNECTION and `OPA_TRINO` and states that the export applies only the `LAKEKEEPER` permission check
* *AND* the export SHALL NOT create the table
