# Feature: EXPORT INTO SCRIPT Permission Check

The export refuses a write that the exporting Exasol user holds no Lakekeeper grant for. When the CONNECTION payload sets `permission_check` to `LAKEKEEPER`, the export maps the exporting user to a Lakekeeper principal and asks Lakekeeper whether that principal may make the write, before it reads any source row. One CONNECTION therefore serves the virtual schema and the export under one policy.

## Background

* Statement and options: export/export-options § Background.
* The fields `permission_check` and `user_mapping` and the mapping of a user to a principal: access-control/lakekeeper-permission-check § Background.
* The export checks one action per statement: `commit` on the table it appends to, `create_table` on the existing namespace of a new table, or `create_namespace` on the warehouse when any level of the namespace is missing. The Lakekeeper grants `modify`, `create`, and `create` on those objects, or on an object above them, allow the actions.
* To check another identity, the CONNECTION's identity needs a Lakekeeper grant that includes `can_read_assignments` on the checked object, for example `manage_grants`.
* A denial names the Exasol user, the principal, the table or namespace the export writes, and the denied action.

## Scenarios

### Scenario: Appending needs the commit action on the table

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, an existing table, and a source whose rows raise an error when they are read
* *WHEN* a user whose principal holds `create` but not `modify` on the table's namespace exports into the table, with or without `SINGLE_COMMIT`
* *THEN* the export SHALL fail with a denial that names the table and `commit`, before any source row is read
* *AND* the table SHALL gain no snapshot
* *WHEN* the principal holds `modify` on the namespace and the user exports a readable source
* *THEN* the export SHALL append every source row

### Scenario: Creating a table needs the create_table action on its namespace

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, and a table that does not exist in an existing namespace
* *WHEN* a user whose principal holds only `select` on the namespace exports into the table, with or without `SINGLE_COMMIT`
* *THEN* the export SHALL fail with a denial that names the table, the namespace, and `create_table`, before any source row is read
* *AND* the export SHALL NOT create the table
* *WHEN* the principal holds `create` on the namespace and the user exports a readable source with several writers
* *THEN* every writer SHALL commit its rows into the one new table

### Scenario: Creating a namespace needs the create_namespace action on the warehouse

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, and a namespace that does not exist
* *WHEN* a user whose principal holds `create` on another namespace only exports into a table of the missing namespace
* *THEN* the export SHALL fail with a denial that names the namespace and `create_namespace`, before any source row is read
* *AND* the export SHALL NOT create the namespace
* *WHEN* the principal holds `create` on the warehouse
* *THEN* the export SHALL create the namespace and the table and write every source row

### Scenario: A direct call of the writer is checked like the export

* *GIVEN* a user who may run the export script, and a table that another user's export created
* *WHEN* the user calls `LAKEHOUSE_EXPORT` in a `SELECT` with a forged writer spec that appends to that table without a grant for `commit`, or creates a table without a grant for `create_table`
* *THEN* the writer SHALL fail with the denial the export gives, and SHALL write nothing
* *WHEN* the user's principal holds `create` on the namespace and the forged writer spec claims to create that table under the export ID of the other user's export
* *OR* the forged writer spec claims to create a table that an earlier export of the same session created, under the export ID of that export
* *THEN* the writer SHALL refuse the writer spec, and the table SHALL gain no snapshot

### Scenario: A user that user_mapping cannot map exports nothing

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, and a user whose name `user_mapping` maps to no valid principal
* *WHEN* the user exports a source through that CONNECTION
* *THEN* the export SHALL fail before any catalog request and before any source row is read, with an error that names the user and states that `user_mapping` cannot map it

### Scenario: A check that Lakekeeper does not answer refuses the export

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER` and whose identity may not read the grants on the checked object, such as one that holds `manage_grants` on a namespace only while the export creates another namespace
* *WHEN* a user exports a source through that CONNECTION
* *THEN* the export SHALL fail before any source row is read, with an error that names the HTTP status, `CannotInspectPermissions`, and the object on which the identity needs `can_read_assignments`
* *AND* the error MUST NOT contain a credential of the CONNECTION or a bearer token

### Scenario: The export refuses the permission fields that the adapter refuses, with the same error

* *GIVEN* a CONNECTION whose permission fields `CREATE VIRTUAL SCHEMA` refuses, such as a `user_mapping` that is a JSON number, is empty under `permission_check`, or does not compile, an unknown `permission_check` value, or `OPA_TRINO` without `opa_policy_uri`
* *WHEN* a user exports a source through that CONNECTION
* *THEN* the export SHALL fail before any source row is read, with the error `CREATE VIRTUAL SCHEMA` gives for that CONNECTION

### Scenario: A CONNECTION whose permission check the export cannot apply is refused

* *GIVEN* a source whose rows raise an error when they are read
* *WHEN* a user exports it, with or without `SINGLE_COMMIT`, through a CONNECTION that sets `permission_check` to `OPA_TRINO`, or to `LAKEKEEPER` with a catalog URI that does not end in `/catalog`
* *THEN* the export SHALL fail before any source row is read, with an error that names the CONNECTION and the reason
* *AND* the export SHALL NOT create the table
* *AND* a CONNECTION that sets `user_mapping`, `opa_policy_uri`, `opa_row_filters_uri`, or `opa_trino_catalog` as a string and no `permission_check`, or an empty one, SHALL export as it does without any of these fields
