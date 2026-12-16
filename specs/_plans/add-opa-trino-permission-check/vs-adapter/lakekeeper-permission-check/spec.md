# Feature: Lakekeeper Permission Check

The adapter refuses a query over a table that the querying Exasol user holds no Lakekeeper grant to read. When the CONNECTION payload of a virtual schema sets `permission_check` to `LAKEKEEPER`, the adapter maps the querying user to a Lakekeeper principal with the payload's `user_mapping` template and asks Lakekeeper whether that principal can read each table before the statement first reads it. Each pushdown request sends at most one batch-check, for the tables that no earlier pushdown of the statement checked. Without that field the adapter contacts no management API. The policy lives in the CONNECTION, so a user who can alter the virtual schema but not its CONNECTION cannot change it.

<!-- DELTA:CHANGED -->
## Background

* `permission_check` and `user_mapping` are fields of the CONNECTION payload (`connection/connection-credentials`). The check is on when `permission_check` is `LAKEKEEPER`, in any letter case, and then `user_mapping` is required. `OPA_TRINO` selects `vs-adapter/opa-permission-check` instead, and an absent or empty `permission_check` turns both checks off and ignores `user_mapping`.
* The adapter reads the policy with the CONNECTION, on every createVirtualSchema, refresh, and setProperties request and once per statement for its pushdowns, so an `ALTER CONNECTION` applies from the next statement.
* To check another identity, the CONNECTION's identity needs a Lakekeeper grant that includes `can_read_assignments` on each checked table, for example `manage_grants` on the warehouse or the namespace.
* `user_mapping` is a template whose one variable, `user`, holds the querying user's name exactly as Exasol reports it, which is uppercase for an undelimited name. The mapped id is the output without leading and trailing whitespace. The adapter assumes no id format, but refuses an id that is empty or holds a whitespace or control character.
* A template may use conditions, lookup tables, filters, and tests, and may span several indented lines, written as `\n` escapes inside the JSON payload. It cannot include other templates. A lookup of a missing value fails the query instead of yielding a partial id, and a template that runs too long is refused.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: Invalid permission fields are rejected before the catalog is contacted

* *GIVEN* a CONNECTION payload that sets `permission_check` to a value other than `LAKEKEEPER` or `OPA_TRINO` in any letter case, sets `permission_check` or `user_mapping` to a JSON value that is not a string, or sets `permission_check` to `LAKEKEEPER` with an absent or empty `user_mapping` or one that does not compile, such as `oidc~{{ user|lower @corp.net`
* *WHEN* the adapter handles a createVirtualSchema, refresh, setProperties, or pushdown request through that CONNECTION
* *THEN* the adapter SHALL return an error that names the CONNECTION, without contacting the catalog, and MUST NOT fall back to running with the check off
* *AND* an unrecognized-value error SHALL name the value and the accepted values `LAKEKEEPER` and `OPA_TRINO`, and SHALL state that an absent `permission_check` turns the check off
* *AND* a type error SHALL name the field and state that its value MUST be a JSON string
* *AND* a `user_mapping` error SHALL state that the template does not compile and give the line of the mistake
* *AND* no error message SHALL contain a credential value
<!-- /DELTA:CHANGED -->
