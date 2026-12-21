# Feature: Scan-Spec Credential Reference

The scan spec carries the Exasol CONNECTION name instead of storage credentials, and the scan UDF resolves the credentials at execution time through `ctx.connection()`. A credential the CONNECTION does not state, such as a vended credential or an assumed AWS role's session credential, travels only inside an AES-GCM-sealed envelope. Vending without key material is refused at plan time.

<!-- DELTA:CHANGED -->
## Background

* The pushdown response is the leak surface, because `EXPLAIN VIRTUAL` returns it verbatim. Profiling and audit `SQL_TEXT` carry only the user's literal statement.
* A CONNECTION-supplied credential never appears in returned SQL. In the scan spec and the returned SQL, a vended or assumed-role session credential appears only inside the sealed envelope. A file table's `FILE_URL` result values are the one exception, and `catalog/lakekeeper-file-tables` states it.
* The sealed envelope defeats plaintext reads, not offline cryptanalysis (`docs/security.md`).
* `ctx.connection()` is engine-local, not a catalog round-trip. The wire wrapper exposes no secret accessor.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: No credential appears in the generated SQL for any query shape

* *GIVEN* any pushdown request shape (raw scan, top-N, single-group or grouped aggregate, COUNT(DISTINCT), or join), over any table including a Lakekeeper file table, with or without vended credentials
* *WHEN* the adapter returns the scan-driving SQL
* *THEN* the SQL MUST NOT contain any credential value, in any encoding
* *AND* the SQL SHALL name the CONNECTION when nothing is sealed, and its sealed envelope SHALL open to the storage backend the scan uses when something is
<!-- /DELTA:CHANGED -->
