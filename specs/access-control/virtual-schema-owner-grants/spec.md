# Feature: Virtual Schema Owner Grants

A virtual schema reads its CONNECTION with the grants of its owner. The owner, a user or a role, holds `EXECUTE` on the adapter, scan, and distributor scripts and the CONNECTION grants of the adapter and scan scripts, directly or through a role, scoped to each script or to the script schema. A reader needs only `CREATE SESSION` and `SELECT` on the virtual schema.

## Background

* The adapter script reads the CONNECTION in the pushdown request, and the scan script reads it again at execution time (`storage-access/scan-spec-credential-reference`). Exasol checks each script's CONNECTION access against the virtual schema's owner, not the querying user.
* An error naming a CONNECTION carries the SLC's reason and never a credential value.

## Scenarios

### Scenario: The scan script needs the owner's CONNECTION grant

* *GIVEN* a deployment with the adapter grant already in place
* *WHEN* a scan runs
* *THEN* the scan script SHALL additionally need `GRANT ACCESS ON CONNECTION ... FOR SCRIPT <schema>.LAKEHOUSE_SCAN TO <owner>` or the same grant `FOR SCHEMA <schema>`, and a missing grant SHALL fail with a named error and no inline fallback
* *AND* that grant SHALL be checked against the virtual schema's OWNER, not the querying user, so a user holding only `CREATE SESSION` and `SELECT` on the virtual schema, and no privilege on the CONNECTION, SHALL receive the owner's rows
* *AND* when the owner's grant is missing, the error a reader receives SHALL name the CONNECTION, followed by the SLC's reason, and MUST NOT contain any credential value

### Scenario: A role can own the virtual schema and hold its grants

* *GIVEN* a virtual schema whose owner is a role, and the role holds `EXECUTE` on the adapter, scan, and distributor scripts and the script-scoped CONNECTION grants for the adapter and scan scripts
* *WHEN* a reader that holds only `CREATE SESSION` and `SELECT` on the virtual schema, and is not a member of the role, queries it
* *THEN* the reader SHALL receive the owner's rows
* *AND* when the role's scan grant is revoked, the reader's query SHALL fail with the scan's named error

### Scenario: A reader's own CONNECTION grant does not replace the owner's

* *GIVEN* a virtual schema whose owner lacks the CONNECTION grant of the scan script, or of the adapter script
* *AND* a reader that holds that grant itself, and for the adapter script also `GRANT CONNECTION`
* *WHEN* the reader queries the virtual schema
* *THEN* the query SHALL fail with the named error of the script whose owner grant is missing

### Scenario: The CONNECTION's creator grants its own scripts access without a DBA

* *GIVEN* a user without DBA privileges that owns the schema of the adapter, scan, and distributor scripts and created the CONNECTION
* *WHEN* it grants itself the script-scoped CONNECTION grants and creates a virtual schema, as the install script's template prints
* *THEN* a reader SHALL receive the owner's rows

### Scenario: A user owner can hold the CONNECTION grants through a role

* *GIVEN* a virtual schema whose owner is a user that owns the schema of the adapter, scan, and distributor scripts, and holds the script-scoped CONNECTION grants only through a role it is a member of, as the install script's template offers
* *WHEN* a reader queries the virtual schema
* *THEN* the reader SHALL receive the owner's rows
* *AND* another user holding only `CREATE SESSION` and that role SHALL create a virtual schema and serve its rows to a reader
* *AND* when the role is revoked from the owner, the reader's query SHALL fail with the adapter's named error

### Scenario: Schema-scoped grants survive a re-install, script-scoped grants do not

* *GIVEN* a script schema that holds the adapter, scan, and distributor scripts
* *AND* one virtual schema whose owner holds only `GRANT EXECUTE ON SCHEMA` and `GRANT ACCESS ON CONNECTION ... FOR SCHEMA` on that schema
* *AND* another virtual schema whose owner holds `EXECUTE` on each script and the script-scoped CONNECTION grants
* *WHEN* the scripts are re-created with `CREATE OR REPLACE SCRIPT`, as a re-install does
* *THEN* both virtual schemas SHALL return the owner's rows to a reader before the re-install
* *AND* the schema-scoped grants SHALL remain and the first virtual schema SHALL still return the owner's rows to a reader
* *AND* the script-scoped grants SHALL be gone and a reader's query over the second virtual schema SHALL fail with Exasol's insufficient-privilege error on the adapter script
