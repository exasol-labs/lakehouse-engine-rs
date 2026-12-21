# Feature: Scan-Spec Credential Reference

The scan spec carries the Exasol CONNECTION name instead of storage credentials, and the scan UDF resolves the credentials at execution time through `ctx.connection()`. A credential the CONNECTION does not state, such as a vended credential or an assumed AWS role's session credential, travels only inside an AES-GCM-sealed envelope. Vending without key material is refused at plan time.

## Background

* The pushdown response is the leak surface, because `EXPLAIN VIRTUAL` returns it verbatim. Profiling and audit `SQL_TEXT` carry only the user's literal statement.
* A CONNECTION-supplied credential never appears in returned SQL. In the scan spec and the returned SQL, a vended or assumed-role session credential appears only inside the sealed envelope. A file table's `FILE_URL` result values are the one exception, and `catalog/lakekeeper-file-tables` states it.
* The sealed envelope defeats plaintext reads, not offline cryptanalysis (`docs/security.md`).
* `ctx.connection()` is engine-local, not a catalog round-trip. The wire wrapper exposes no secret accessor.

## Scenarios

### Scenario: The scan spec references the CONNECTION by name

* *GIVEN* a virtual schema whose CONNECTION neither sets `use_vended_credentials` nor names `aws_assume_role_arn` (`connection/connection-credentials-assume-role`), so its storage credentials are the CONNECTION's own static credentials
* *WHEN* the adapter builds the scan-driving SQL
* *THEN* the common scan-spec argument SHALL carry the `CATALOG_CONNECTION` name and `ALLOW_HTTP` and no other storage field, and the SQL MUST NOT contain any credential value in any encoding
* *AND* the UDF SHALL re-derive store addressing from the same CONNECTION read, the reference SHALL be carried ONCE in the shard-invariant argument, and a join SHALL carry one reference PER SIDE

### Scenario: Own credentials travel by name and every other credential travels sealed

* *GIVEN* a virtual schema and its CONNECTION
* *WHEN* the adapter builds the storage part of the scan-driving SQL
* *THEN* when the CONNECTION neither sets `use_vended_credentials` nor names `aws_assume_role_arn` (`connection/connection-credentials-assume-role`), the SQL SHALL reference the CONNECTION by name
* *AND* when it sets either and has key material, the SQL SHALL carry the credentials only inside the sealed envelope, and MUST NEVER carry them in plaintext
* *AND* when it sets `use_vended_credentials` and has no key material, the query SHALL fail at plan time with an error that names both remedies (add catalog authentication or disable vending), returns no SQL, and contains no credential
* *AND* key material SHALL mean that at least one of `token`, `client_secret`, `secret_key`, `session_token`, `account_key`, `sas_token` is non-empty, and `access_key` alone SHALL NOT count; a CONNECTION that names a role always has key material, because it requires `secret_key`
* *AND* a join with vended or assumed-role credentials SHALL seal each side separately

### Scenario: The scan UDF resolves the referenced CONNECTION

* *GIVEN* a scan invocation with a storage reference or sealed envelope
* *WHEN* the scan UDF starts
* *THEN* the UDF SHALL call `ctx.connection()`, deserialize into a STORAGE-ONLY projection (nine fields), and derive the backend through the SAME selector the adapter uses
* *AND* for a sealed envelope it SHALL derive the key from password BYTES and open via AEAD
* *AND* a failed open SHALL produce a named error with no plaintext, and an unresolvable CONNECTION SHALL produce a named error with no inline fallback

### Scenario: Error redaction reads from resolved credentials, not the wire spec

* *GIVEN* a scan invocation whose storage resolves to a credential-bearing backend
* *WHEN* the scan builds an error message
* *THEN* value-based redaction SHALL take its secret set from RESOLVED backends, and a join's secret set SHALL be the UNION of both sides
* *AND* the wire wrapper MUST NOT expose a secret accessor (enforced at compile time)

### Scenario: No credential appears in the generated SQL for any query shape

* *GIVEN* any pushdown request shape (raw scan, top-N, single-group or grouped aggregate, COUNT(DISTINCT), or join), over any table including a Lakekeeper file table, with or without vended credentials
* *WHEN* the adapter returns the scan-driving SQL
* *THEN* the SQL MUST NOT contain any credential value, in any encoding
* *AND* the SQL SHALL name the CONNECTION when nothing is sealed, and its sealed envelope SHALL open to the storage backend the scan uses when something is
