# Feature: CONNECTION Grant Failures

A missing grant, a missing or dropped CONNECTION, or a changed CONNECTION fails or changes a query in a defined way: the adapter and the scan each fail with their own named error, Exasol fails a missing `EXECUTE` with its privilege error, and `ALTER CONNECTION` takes effect at the next resolution with its grants kept. A reader cannot run the pushdown plan as its own SQL.

## Background

* The adapter script reads the CONNECTION in the pushdown request, and the scan script reads it again at execution time (`storage-access/scan-spec-credential-reference`). Exasol checks each script's CONNECTION access against the virtual schema's owner, not the querying user.
* An error naming a CONNECTION carries the SLC's reason and never a credential value.

## Scenarios

### Scenario: A missing adapter grant fails with the adapter's named error

* *GIVEN* a virtual schema whose owner holds the scan script's CONNECTION grant but not the adapter script's
* *WHEN* a reader queries the virtual schema
* *THEN* the query SHALL fail with an error stating `CONNECTION '<name>' could not be resolved`, followed by the SLC's reason, distinct from the scan's named error, and MUST NOT contain any credential value

### Scenario: A CONNECTION that does not exist fails with the adapter's named error

* *GIVEN* a `CATALOG_CONNECTION` that names no existing CONNECTION
* *WHEN* a DBA creates a virtual schema with it, or a reader queries a virtual schema whose CONNECTION was dropped
* *THEN* the statement SHALL fail with an error stating `CONNECTION '<name>' could not be resolved`, followed by the SLC's reason

### Scenario: A CONNECTION dropped after planning fails with the scan's named error

* *GIVEN* a scan-driving statement planned while its CONNECTION existed
* *WHEN* the CONNECTION is dropped and the virtual schema's owner runs the statement
* *THEN* the statement SHALL fail with an error stating `the scan cannot access CONNECTION '<name>'`, followed by the SLC's reason

### Scenario: ALTER CONNECTION rotates the CONNECTION and keeps its grants

* *GIVEN* a virtual schema whose owner holds the script-scoped grants on its CONNECTION
* *WHEN* a DBA changes the CONNECTION's storage secret with `ALTER CONNECTION`
* *THEN* the grants SHALL remain and a reader's next query SHALL use the changed secret, with no restart and no credential value in an error
* *AND* after `ALTER CONNECTION` restores the secret, a reader SHALL receive the owner's rows
* *AND* each shard SHALL read the CONNECTION value current at ITS resolution time, and a sealed envelope under a rotated password SHALL fail AEAD with no plaintext

### Scenario: A missing EXECUTE grant of the owner fails the query with Exasol's privilege error

* *GIVEN* a virtual schema whose owner holds every grant, and whose scan of the queried table spans more than one shard
* *WHEN* the owner's `EXECUTE` on the adapter script is revoked and a reader queries the virtual schema
* *THEN* the query SHALL fail with `insufficient privileges for calling adapter script`
* *AND* when the owner's `EXECUTE` on the scan script or the distributor script is revoked instead, the query SHALL fail with `insufficient privileges for calling script`
* *AND* a query whose scan spans a single shard MUST NOT call the distributor, so it SHALL succeed without the owner's `EXECUTE` on the distributor script

### Scenario: A virtual schema reader can read the pushdown plan but cannot execute it

* *GIVEN* a virtual schema whose owner holds `EXECUTE` on the adapter, scan, and distributor scripts and the script-scoped CONNECTION grant
* *AND* a reader that holds only `CREATE SESSION` and `SELECT` on the virtual schema, and holds no `EXECUTE` privilege on any of the three scripts and no `EXECUTE ANY SCRIPT` privilege, neither directly nor through a role
* *WHEN* the reader takes the scan-driving statement that `EXPLAIN VIRTUAL` returns for a query over the virtual schema and submits it verbatim as its own SQL
* *THEN* Exasol SHALL reject the statement with an insufficient-privilege error on the script call, and that error MUST NOT contain any CONNECTION credential value
* *AND* the reader's ordinary query over the virtual schema SHALL still return the owner's rows, because the denial applies only to a direct script call and not to the scan the virtual schema runs on the reader's behalf
* *AND* the virtual schema's owner SHALL run the same statement, because it holds the script and CONNECTION grants
