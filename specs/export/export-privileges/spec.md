# Feature: EXPORT INTO SCRIPT Privileges and Installation

The export script needs a script-scoped CONNECTION grant of its own. With `--with-export` the installer creates the script and prints the grants as a template. The script reads no CONNECTION value into any SQL or error text. When the CONNECTION sets `permission_check` to `LAKEKEEPER`, the export also asks Lakekeeper whether the exporting user may make each write.

## Background

* Statement and options: export/export-options § Background.
* An exporting user needs the `EXPORT` system privilege, `EXECUTE` on `LAKEHOUSE_EXPORT`, and `GRANT ACCESS ON CONNECTION <connection> FOR SCRIPT <schema>.LAKEHOUSE_EXPORT`, granted directly or through a role.
* The Lakekeeper check maps the exporting Exasol user to a principal through `user_mapping`, as access-control/lakekeeper-permission-check § Background states. The export itself writes as the CONNECTION's catalog identity.
* Lakekeeper answers a check for another identity only when the CONNECTION's identity holds `can_read_assignments` on what is checked, which `manage_grants` on the warehouse includes.

## Scenarios

### Scenario: A user who holds the export privileges exports rows

* *GIVEN* a user who holds the privileges § Background lists through one role, and no other privilege on the CONNECTION
* *WHEN* the user exports a table they may read
* *THEN* the export SHALL succeed and report the table's row count

### Scenario: A missing script-scoped CONNECTION grant fails with a named error

* *GIVEN* a user who holds every export privilege except `GRANT ACCESS ON CONNECTION ... FOR SCRIPT <schema>.LAKEHOUSE_EXPORT`
* *AND* a source whose rows raise an error when they are read
* *WHEN* the user exports it
* *THEN* the export SHALL fail before any source row is read
* *AND* the error SHALL name the CONNECTION, `LAKEHOUSE_EXPORT`, and the user

### Scenario: An append needs the Lakekeeper commit action on the table

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, an existing table, and a source whose rows raise an error when they are read
* *WHEN* a user whose principal Lakekeeper denies `commit` on the table exports the source into it, with or without `SINGLE_COMMIT = 'true'`
* *THEN* the export SHALL fail before any source row is read, with an error that names the user, the principal, the table, and `commit`, and the table SHALL gain no snapshot
* *AND* a user whose principal holds `modify` on the table SHALL append to it, and SHALL be refused from the next export on once that grant is revoked

### Scenario: Creating a table needs the Lakekeeper create_table action on the namespace

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, and an existing namespace without the target table
* *WHEN* a user whose principal Lakekeeper denies `create_table` on the namespace exports into the table, with or without `SINGLE_COMMIT = 'true'`
* *THEN* the export SHALL fail before any source row is read, with an error that names the user, the principal, the namespace, and `create_table`, and SHALL NOT create the table
* *AND* a user whose principal holds `create` on the namespace SHALL create the table with the source rows, and SHALL be refused an append to it without `modify` on the table

### Scenario: Creating a namespace needs the Lakekeeper create_namespace action on the warehouse

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, and a target namespace that does not exist, at the top level or below an existing namespace
* *WHEN* a user whose principal Lakekeeper denies `create_namespace` on the warehouse exports into a table of that namespace
* *THEN* the export SHALL fail before any source row is read, with an error that names the user, the principal, the warehouse, and `create_namespace`, and SHALL NOT create the namespace
* *AND* a user whose principal holds `create` on the warehouse SHALL create the namespace and the table

### Scenario: A direct call of the writer does not skip the permission check

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, and a user who holds the export privileges
* *WHEN* the user calls `LAKEHOUSE_EXPORT` in a `SELECT` with a writer spec of their own
* *THEN* the writer SHALL refuse an append without `commit` on the table, and a table creation without `create_table` on the namespace, and SHALL write nothing
* *AND* a user whose principal holds `create` on the namespace and no `modify` on an existing table SHALL NOT add rows to it by naming its `lakehouse.export-id`, or by repeating the writer spec that created it, in a later statement

### Scenario: An export whose permission check cannot be made is refused

* *GIVEN* a CONNECTION that sets `permission_check` to `LAKEKEEPER`, and a source whose rows raise an error when they are read
* *WHEN* a user exports the source while the CONNECTION's identity may not read the assignments of the target, or while `user_mapping` maps the user to no principal
* *THEN* the export SHALL fail before any source row is read and SHALL write nothing
* *AND* the error SHALL state that the identity needs `can_read_assignments`, or name the user and state why `user_mapping` cannot map it

### Scenario: No CONNECTION value appears in the generated SQL or an error

* *GIVEN* a CONNECTION whose address, user, and password are known
* *WHEN* an export succeeds, or fails in any way this feature describes
* *THEN* the SQL that `LAKEHOUSE_EXPORT` generates SHALL carry the CONNECTION name and no value of the CONNECTION
* *AND* no error message SHALL contain the CONNECTION's password

### Scenario: The installer creates the export script and prints the export grants only on request

* *GIVEN* the install script has uploaded the engine `.so`
* *WHEN* it runs without `--with-export`
* *THEN* it SHALL create no `LAKEHOUSE_EXPORT` script and print no export role lines
* *WHEN* it runs with `--with-export`
* *THEN* it SHALL create `LAKEHOUSE_EXPORT` as a RUST SET script with dynamic input that returns `DECIMAL(18,0)` and references the same `.so` as the other scripts
* *AND* the printed next-step template SHALL create one export role, `LAKEHOUSE_EXPORT_ROLE_<schema>`, that holds the privileges § Background lists for the template's CONNECTION, and SHALL tell the operator to grant that role to each exporting user
* *AND* the template SHALL print the export role lines for every installing user, including `SYS`
* *AND* the install script SHALL NOT run any of the export role's statements
