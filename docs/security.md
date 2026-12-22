[lakehouse-engine](../README.md) › [Docs](index.md) › Security

---

# Security

The catalog CONNECTION carries credentials that reach object storage and the catalog.

## Privilege model

A virtual schema runs its scripts with the privileges of its **owner**, not of the querying user. Every script and CONNECTION grant therefore goes to the owner.

### Reader grants

A user who only queries the virtual schema needs two grants:

```sql
GRANT CREATE SESSION TO <reader>;
GRANT SELECT ON SCHEMA <vs> TO <reader>;
```

A reader needs no `EXECUTE` on a script, no grant on the CONNECTION, and no role membership. A CONNECTION grant to a reader has no effect on its queries, because only the owner's grants count. Do not grant `ACCESS` on the CONNECTION for `LAKEHOUSE_SCAN`: it is half of what a user needs to [bypass the adapter](#who-can-bypass-the-adapter). The [export role](#export-grants) grants no access for `LAKEHOUSE_SCAN`, so a reader that also exports holds that role in addition to the reader grants.

### Owner grants

Any owner other than `SYS` or a DBA, whether a user or a role, needs:

- `EXECUTE` on `LAKEHOUSE_ADAPTER`, `LAKEHOUSE_SCAN`, and `LAKEHOUSE_DISTRIBUTE_FILES`.
- `ACCESS` on the CONNECTION for `LAKEHOUSE_ADAPTER` and `LAKEHOUSE_SCAN`, because both scripts read it.
- `CREATE VIRTUAL SCHEMA`, if it creates the virtual schema itself.

The owner can hold each grant directly or through a role it holds. Grant them before `CREATE VIRTUAL SCHEMA`, because creating the virtual schema already runs the adapter as its owner. Choose one of three forms.

**Per script.** A re-install drops these grants (see [Re-installing](#re-installing)).

```sql
GRANT EXECUTE ON SCRIPT <schema>.LAKEHOUSE_ADAPTER          TO <owner>;
GRANT EXECUTE ON SCRIPT <schema>.LAKEHOUSE_SCAN             TO <owner>;
GRANT EXECUTE ON SCRIPT <schema>.LAKEHOUSE_DISTRIBUTE_FILES TO <owner>;
GRANT ACCESS ON CONNECTION <conn> FOR SCRIPT <schema>.LAKEHOUSE_ADAPTER TO <owner>;
GRANT ACCESS ON CONNECTION <conn> FOR SCRIPT <schema>.LAKEHOUSE_SCAN    TO <owner>;
```

**Per scripts' schema.** These two grants survive a re-install:

```sql
GRANT EXECUTE ON SCHEMA <schema> TO <owner>;
GRANT ACCESS ON CONNECTION <conn> FOR SCHEMA <schema> TO <owner>;
```

They also cover scripts created or replaced in `<schema>` later. Anyone who can put a script there that the owner runs, including the owner itself, can read the CONNECTION's secret with it. Prefer the per-script form unless that is acceptable.

**Unscoped CONNECTION access.** This `ACCESS` grant names no script and no schema. With `EXECUTE` on the scripts' schema, these two grants also survive a re-install:

```sql
GRANT EXECUTE ON SCHEMA <schema> TO <owner>;
GRANT ACCESS ON CONNECTION <conn> TO <owner>;
```

Any script the owner runs, in any schema, can then read the CONNECTION's secret. This is wider than the per-schema form. Use it only for an owner that may read the secret anyway.

### The install script's template

The install script prints the per-script CONNECTION grants as a template with two options. Run one of them. Option 1 grants them to the installing user, which owns `<schema>`, so it needs no `EXECUTE` grant, and it owns the virtual schemas it creates. It still needs `CREATE VIRTUAL SCHEMA` to create one. Run the grants as the user that created the CONNECTION, which needs no DBA privilege, or as a DBA. Run them again after a re-install.

Option 2 puts all the [owner grants](#owner-grants) in their per-script form on the role `LAKEHOUSE_ENGINE_ROLE_<schema>`, so any user that gets the role can create and own a virtual schema. Run it as a DBA, because creating a role needs `CREATE ROLE` and granting one needs `GRANT ANY ROLE`, even for the role's creator. The role is for owners only. Never grant it to a reader. After a re-install, run its `GRANT EXECUTE` and `GRANT ACCESS` statements again. The role and its members remain.

### A role as owner

A role can own the virtual schema. Give the role the owner grants above, create the virtual schema, then hand it to the role as a DBA, because `CHANGE OWNER` needs `ALTER ANY VIRTUAL SCHEMA`:

```sql
ALTER VIRTUAL SCHEMA <vs> CHANGE OWNER <role>;
```

Readers still need only the reader grants, not membership in the role. Every member of the role acts as the owner, so it can [bypass the adapter](#who-can-bypass-the-adapter) and turn off the [Lakekeeper](#lakekeeper-permission-check) or [OPA](#opa-permission-check) permission check. Grant the role only to administrators.

### Export grants

A user who runs `EXPORT ... INTO SCRIPT <schema>.LAKEHOUSE_EXPORT` (see [Export](export.md)) holds the export role, not the engine role. The installer prints the role's statements in its next-step template only when you pass `--with-export`, and runs none of them, because it runs before any CONNECTION exists. Create the CONNECTION, run the statements as a DBA, then grant the role to each exporting user:

```sql
CREATE ROLE LAKEHOUSE_EXPORT_ROLE_<schema>;
GRANT EXPORT TO LAKEHOUSE_EXPORT_ROLE_<schema>;
GRANT EXECUTE ON SCRIPT <schema>.LAKEHOUSE_EXPORT TO LAKEHOUSE_EXPORT_ROLE_<schema>;
GRANT ACCESS ON CONNECTION <conn> FOR SCRIPT <schema>.LAKEHOUSE_EXPORT TO LAKEHOUSE_EXPORT_ROLE_<schema>;

GRANT LAKEHOUSE_EXPORT_ROLE_<schema> TO <user>;
```

The export names the CONNECTION in a `WITH CATALOG_CONNECTION` option, never in an `AT` clause, so the role needs no `CONNECTION` privilege. The script-scoped `ACCESS` grant alone decides who exports through which CONNECTION. Unless the CONNECTION sets a permission check, grant the role only to users who may use the CONNECTION's credentials.

The export acts as the CONNECTION's catalog identity and writes with its storage credentials, not as the exporting user. Without a permission check, an exporting user can therefore create a table anywhere that identity may create one, and append rows to any table that identity may write, including tables that other engines created. Through a CONNECTION with `"permission_check": "LAKEKEEPER"`, the exporting user also needs a right on the target in Lakekeeper (see [Exports under the check](#exports-under-the-check)). The export refuses a CONNECTION with `"permission_check": "OPA_TRINO"`.

### Re-installing

Re-running the installer replaces the scripts with `CREATE OR REPLACE SCRIPT`. That drops every per-script grant on them, `EXECUTE` and `ACCESS` alike, including those of the install script's role, so queries fail until you issue the grants again. This includes the export role's `EXECUTE` and `ACCESS` grants on `LAKEHOUSE_EXPORT`: run those two statements again. Per-schema grants and unscoped CONNECTION access survive.

### Missing grants

A missing owner grant fails every reader's query with one of these errors:

| Error contains | Cause |
|----------------|-------|
| `insufficient privileges for calling adapter script` | The owner lacks `EXECUTE` on `LAKEHOUSE_ADAPTER`. |
| `CONNECTION '<conn>' could not be resolved` | The CONNECTION does not exist, or the owner lacks `ACCESS` on it for `LAKEHOUSE_ADAPTER`. |
| `insufficient privileges for calling script` | The owner lacks `EXECUTE` on `LAKEHOUSE_SCAN` or `LAKEHOUSE_DISTRIBUTE_FILES`. |
| `the scan cannot access CONNECTION '<conn>'` | The CONNECTION does not exist, or the owner lacks `ACCESS` on it for `LAKEHOUSE_SCAN`. |

Each CONNECTION error ends with the database's reason, which tells the two causes apart. Grant `ACCESS ON CONNECTION <conn> FOR SCRIPT <schema>.<script>`, or `FOR SCHEMA <schema>`, to the owner, directly or through a role. A querying user needs no CONNECTION privilege.

A scan that fits in one shard, such as a scan of one data file, does not call `LAKEHOUSE_DISTRIBUTE_FILES`. A missing `EXECUTE` on it therefore fails only the queries whose scan spans several shards.

## Plan text and plan execution

Any user who can query the virtual schema can read the scan plan that `EXPLAIN VIRTUAL` returns, and pushdown-path errors carry the same SQL. The plan names the table root, the bucket layout, file names and byte sizes, and the CONNECTION, but no credential value. A sealed vended-credential envelope travels in it as ciphertext that only the CONNECTION password opens (see [Sealed vended-credential envelope](#sealed-vended-credential-envelope)).

### Who can bypass the adapter

A user who submits a scan plan directly, instead of querying the virtual schema, bypasses every check the adapter makes, including the [Lakekeeper](#lakekeeper-permission-check) and the [OPA](#opa-permission-check) permission check. That user can also edit the plan. Running a plan needs both:

- `EXECUTE` on `LAKEHOUSE_SCAN`.
- `ACCESS` on the CONNECTION for `LAKEHOUSE_SCAN`.

The virtual schema's owner holds both, and so does every member of a role that owns it. A reader with only the [reader grants](#reader-grants) holds neither, and Exasol refuses its plan with `insufficient privileges for calling script`. Grant these privileges only to users who may read every table the CONNECTION can read.

### Who can bypass the export script

A holder of the [export role](#export-grants) can call `LAKEHOUSE_EXPORT` directly in a `SELECT`, with a forged writer spec and any rows. That call runs the writer and skips every check the export call makes: the options, the writer count, and `SINGLE_COMMIT`. The writer therefore treats its writer spec as untrusted input. Such a call can carry its own `allow_http`, so it can send requests over plain HTTP without the statement's `ALLOW_HTTP`.

Grant the export role for a CONNECTION without a permission check only to users who may write any rows into any table through it.

Through a CONNECTION with `"permission_check": "LAKEKEEPER"`, the writer accepts only a writer spec that an `EXPORT` statement of the same Exasol user generated. The export signs the user and the whole writer spec with a key derived from the CONNECTION password, and each writer refuses a spec whose signature does not match, before it sends any request. The writer then asks Lakekeeper again. These limits remain:

- **Replay.** A user who captures the signed writer spec of their own export can call the writer with it again, with other rows. The writer still asks Lakekeeper, so the call reaches only a target the user holds the right on, or the table that this export created.
- **A wider `ACCESS` grant.** The signature assumes that exporting users hold only the script-scoped `ACCESS` grant of the [export role](#export-grants). With a per-schema or unscoped grant, a user's own script can read the CONNECTION password and sign any spec.
- **A changed password.** An `ALTER CONNECTION` that changes the password while an export runs fails the writers that have not opened the table yet, because their signature no longer matches.

## Lakekeeper permission check

When the CONNECTION payload of a virtual schema sets `"permission_check": "LAKEKEEPER"`, the adapter maps the querying Exasol user to a Lakekeeper principal through the payload's `user_mapping` and refuses a query over any table that principal may not read. The check runs when the adapter plans a query, so it covers `SELECT` and `EXPLAIN VIRTUAL`. Creating, refreshing, or altering a virtual schema lists tables as the CONNECTION's identity and checks no user.

A user who can [bypass the adapter](#who-can-bypass-the-adapter) bypasses this check too, because the adapter never plans that user's scan and Lakekeeper is never asked.

### Setup

The check needs the Iceberg REST or the `LAKEKEEPER` catalog kind, a catalog URI that ends in `/catalog` (a gateway that rewrites paths is not supported), and a Lakekeeper server with an authorization backend such as OpenFGA. Every other catalog kind fails with `permission_check = 'LAKEKEEPER' requires the Iceberg REST or the LAKEKEEPER catalog kind`. Under the `LAKEKEEPER` kind, the check covers generic tables too.

Grant the CONNECTION's identity `manage_grants` on the warehouse or on the namespace. Lakekeeper answers a check for another identity only when the caller holds `can_read_assignments` on each checked table. Without that grant, every query fails with 403 `CannotInspectPermissions`. The same grant lets the identity manage grants, so the CONNECTION's client secret is a grant-administration credential.

If users also export through the CONNECTION, grant its identity `manage_grants` on every namespace they export into, or on the warehouse. An export that may create a top-level namespace needs it on the warehouse.

Add both fields to the CONNECTION payload of the [Lakekeeper recipe](catalogs.md#lakekeeper-oidc-via-keycloak--seaweedfs):

```json
"permission_check": "LAKEKEEPER",
"user_mapping":     "oidc~{{ user|lower }}@corp.net"
```

The payload is JSON, so a template of several lines is written with `\n` escapes and a double quote inside it as `\"`.

The adapter reads the policy with the CONNECTION on every create, refresh, and `SET`, and once per statement for its queries, so an `ALTER CONNECTION` applies from the next statement.

Grant each table in Lakekeeper to the principal that `user_mapping` produces for the Exasol user. Lakekeeper accepts a grant to a principal that has never logged in. A Lakekeeper server started with `LAKEKEEPER__OPENID_SUBJECT_CLAIM=preferred_username` builds the Lakekeeper user id from the token's `preferred_username` claim, so a mapping can reproduce a user name instead of an opaque subject.

### user_mapping

`user_mapping` is a Jinja-syntax template with one variable, `user`. The adapter renders it with MiniJinja, so the template can use MiniJinja's built-in filters and tests, such as `lower`, `replace`, and `startingwith`. Exasol reports an undelimited user name in uppercase, so `ALICE` is the value for `alice`. The trimmed output is the Lakekeeper user id. For an OIDC login that id is `oidc~<subject>`, where the subject comes from the token's `oid` claim, then its `sub` claim. The adapter assumes no id format.

- `oidc~{{ user|lower|replace("_", ".") }}@corp.net` maps `ALICE_COOPER` to `oidc~alice.cooper@corp.net`.
- `oidc~{% if user is startingwith("BI_") %}svc-reporting{% else %}{{ user|lower }}{% endif %}@corp.net` maps `BI_TABLEAU` and `BI_POWERBI` to the one principal `oidc~svc-reporting@corp.net`.

The adapter refuses a query when the request names no user, when the template fails to render, or when the id is empty or holds a whitespace or control character. It refuses the user before it assumes an AWS IAM role or sends any catalog request. A `permission_check` or `user_mapping` value that is not a JSON string, and a template that does not compile, reject create, refresh, `SET`, and every query through the CONNECTION. The adapter trusts the template author and checks neither the uniqueness nor the owner of a principal. An export through the CONNECTION follows the same rules.

### What the check enforces

A user can query a table only if Lakekeeper allows the mapped principal to read it. This holds for every query shape, including aggregates, filters, and joins. Each table in a join counts separately, so a join succeeds only when the user may read both tables.

The adapter asks Lakekeeper before the statement first reads a table. Exasol sends each UNION ALL branch, CTE reference, and subquery as its own pushdown request, and each request checks, in one batch, the tables that no earlier request of the statement checked. If the user may not read one or more of those tables, the whole query is refused, and the error names each table of that request the user may not read and no other. A statement whose branches read different forbidden tables is refused at the first such branch that Exasol plans, so its error names only that branch's tables. Lakekeeper reports a missing table as denied, so the error cannot tell a missing table from a forbidden one. Example error for a join without grants:

```text
the Lakekeeper permission check refuses the query: Exasol user 'LK_PERM_JOINONE', mapped by 'user_mapping' to the Lakekeeper principal 'oidc~lk.joinone@lakehouse.test', may not read e2e_lakehouse.fact_orders, e2e_lakehouse.dim_customer. Lakekeeper denies read_data on each, or the table does not exist. Only a Lakekeeper grant that names the principal 'oidc~lk.joinone@lakehouse.test' lets this user read a table
```

If Lakekeeper is unreachable or does not answer within 30 seconds, retries included, every query on the virtual schema is refused.

### Exports under the check

`EXPORT ... INTO SCRIPT` through the CONNECTION maps the exporting user in the same way and asks Lakekeeper for one right: `commit` on a table that exists, `create_table` on the namespace of a new table, or `create_namespace` on the deepest existing level, or on the warehouse, when a level of the namespace is missing. [Export](export.md#permission-check) lists the grants that give each right. The user who runs the statement counts, not the owner of a view it reads.

The statement asks before it reads any source row and before it creates anything, so a refused export creates no namespace and no table and adds no snapshot. Each writer asks once more, when it opens the table, for `commit` when it appends and for `create_table` when the export creates the table. Example error:

```text
LAKEHOUSE_EXPORT: the Lakekeeper permission check refuses the export: Exasol user 'ALICE', mapped by 'user_mapping' to the Lakekeeper principal 'oidc~alice@lakehouse.test', may not write into namespace 'manual'. Lakekeeper denies create_table on it, or it does not exist. Only a Lakekeeper grant that names the principal 'oidc~alice@lakehouse.test' lets this user export into it
```

- A right revoked while the export runs refuses each writer that has not opened the table yet. The namespace that the export created stays, and so do the rows of writers that already committed, because each writer commits on its own. `SINGLE_COMMIT = 'true'` avoids partial rows. A writer that has opened the table finishes.
- A refusal shows whether the target table exists, because it names `commit` or `create_table`.
- The export changes no grant in Lakekeeper. A table it creates belongs to the CONNECTION's identity, so the exporting user needs a further grant to append to it or read it.

### What the check does not enforce

- **Table listing.** Every user who may query the virtual schema sees all table names, column names, and column types, including those of tables the user cannot read. Querying such a table is refused.
- **Storage access.** Data is read with the CONNECTION's storage credentials, including credentials that Lakekeeper vends, and these are not scoped to the querying user. The check is enforced by the adapter, not by the catalog or the storage layer.
- **Users who can bypass the adapter.** The virtual schema's owner, every member of an owning role, and every other user listed in [Who can bypass the adapter](#who-can-bypass-the-adapter) can run a scan plan without the check. A reader with only the reader grants cannot obtain a scan plan for a table it may not read, or run one captured by another user.
- **Exports through another CONNECTION.** The check covers an export only when the export's own CONNECTION sets it. A user with the [export role](#export-grants) for a CONNECTION without `permission_check` writes wherever that CONNECTION's identity may write.
- **Exported data.** The check decides where a user may write, not what: an export writes whatever rows its source query returns.
- **Changing the policy.** Only a user who may alter the CONNECTION can remove `permission_check` or change `user_mapping`. Either change turns the check off, or changes the principal, for every user of the virtual schema. A user with `ALTER` on the virtual schema but no privilege on the CONNECTION gets `insufficient privileges for altering connection`, and its `SET` and `REFRESH` leave the check on.
- **Another CONNECTION.** A user with `ALTER` on the virtual schema can point `CATALOG_CONNECTION` at another CONNECTION that the adapter can read. The check holds only if the virtual schema's owner holds `ACCESS` on no CONNECTION without `permission_check`.

### Editing the policy

- `ALTER CONNECTION` replaces the whole payload, so an edit of `user_mapping` resends every secret, and every secret rotation rewrites the policy.
- Exasol stores the payload without checking it, so a broken policy edit fails the next statement through the CONNECTION, not the `ALTER CONNECTION`.

### Out of scope

The check does not provide row-level or column-level authorization. The [OPA permission check](#opa-permission-check) decides on the columns a query reads and can apply the policy's [row filters](#opa-row-filters), but masks no value. The check does not cover other catalog kinds, and it does not scope storage credentials per user.

## OPA permission check

A deployment that runs Trino with [Open Policy Agent](https://www.openpolicyagent.org/) (OPA) keeps its access policy in OPA. When the CONNECTION payload of a virtual schema sets `"permission_check": "OPA_TRINO"`, the adapter asks OPA the questions Trino asks for reading a table, and refuses the query unless the policy allows every table. The policy needs no change for Iceberg tables; see [Generic tables](#generic-tables) for the others. Like the Lakekeeper check, it covers `SELECT` and `EXPLAIN VIRTUAL`, and it checks no user when a virtual schema is created, refreshed, or altered.

### OPA setup

The check needs the Iceberg REST or the `LAKEKEEPER` catalog kind and a CONNECTION that authenticates with a `token` or with `client_id` and `client_secret`, because OPA is asked with the catalog's bearer token. Any other CONNECTION is refused. Under Iceberg REST the catalog needs no Lakekeeper management API, and the CONNECTION's identity needs no `manage_grants`. OPA must be reachable from the Exasol nodes.

```json
"permission_check":  "OPA_TRINO",
"opa_policy_uri":    "https://opa.internal:8181/v1/data/trino/allow",
"opa_row_filters_uri": "https://opa.internal:8181/v1/data/trino/rowFilters",
"opa_trino_catalog": "lake_prod",
"user_mapping":      "{{ user|lower }}@corp.net"
```

- **`opa_policy_uri`** is the address of the decision that Trino uses, the value of its `opa.policy.uri`. It must be an absolute `http` or `https` URL without user information. Errors show it to querying users, so put no secret in it.
- **`opa_row_filters_uri`** is optional: the address of the row-filter decision, the value of Trino's `opa.policy.row-filters-uri`. With it set, the adapter applies the [row filters](#opa-row-filters) of the policy. It follows the rules of `opa_policy_uri`.
- **`opa_trino_catalog`** is the name of the Trino catalog in the policy. It is sent exactly as written and defaults to `warehouse`.
- **`user_mapping`** follows the [user_mapping](#user_mapping) rules and yields the Trino user name. For the Lakekeeper OPA bridge, leave out the `oidc~` prefix, because the bridge adds it.

After setup, query one table that the policy denies and confirm the refusal. A wrong Trino catalog name can allow every table: the Lakekeeper OPA bridge with `TRINO_ALLOW_UNMANAGED_CATALOGS=true` allows any user every table of a catalog name that it does not manage.

### Generic tables

Under the `LAKEKEEPER` catalog kind, the adapter asks OPA about a [generic table](catalogs.md#lakekeeper-generic-tables-catalog_kind--lakekeeper) exactly as about an Iceberg table. The Lakekeeper OPA bridge v0.15.3 asks Lakekeeper about a `table` and not a `generic-table`, so it refuses every generic table, even one the user holds a grant for. To allow the granted ones, add this rule at the bridge's [`allow_managed` extension point](https://docs.lakekeeper.io/docs/nightly/opa/), as the file `policies/trino/allow_managed.rego`. `opa_policy_uri` stays the same, and Iceberg tables are decided as before:

```rego
package trino

import data.lakekeeper

allow_managed if {
	input.action.operation == "SelectFromColumns"
	table := input.action.resource.table
	is_canonical_tabular_name(table.tableName)
	catalog := catalog_config_by_name[table.catalogName]
	results := lakekeeper.batch_check_results(catalog.lakekeeper_id, [{
		"operation": {"generic-table": {
			"action": {"action": "read_data"},
			"warehouse-id": lakekeeper.warehouse_id_for_name(catalog.lakekeeper_id, catalog.lakekeeper_warehouse),
			"namespace": namespace_for_schema(table.schemaName),
			"table": table.tableName,
		}},
		"identity": {"user": lakekeeper_user_id},
	}])
	results[0].allowed == true
}
```

### What OPA is asked

Each pushdown request that reads a table with a column set that no earlier request of the statement was allowed sends one `AccessCatalog` request, plus one `SelectFromColumns` request per such table. The input for a user mapped to `alice@corp.net` and the source table `Sales.EU.Orders`:

```json
{"input": {
  "context": {"identity": {"user": "alice@corp.net", "groups": []}},
  "action": {"operation": "SelectFromColumns", "resource": {"table": {
    "catalogName": "lake_prod", "schemaName": "sales.eu", "tableName": "orders",
    "columns": ["id", "secret"]}}}}}
```

Schema, table, and column names are lower-cased, as Trino lower-cases them. `columns` holds the columns of the table that the request names in its select list, filter, `GROUP BY`, `HAVING`, `ORDER BY`, or join conditions, and the columns of the table's [row filters](#opa-row-filters), once each and in the table's declared order. `SELECT *` sends every column. A query that reads no column of the table, such as `SELECT COUNT(*)` or `SELECT 1`, sends `"columns": []`, as Trino does, so it runs on a table whose policy denies one of its columns.

Within one statement, a pushdown request that reads exactly a column set that OPA allowed for the table asks nothing again. Any other column set, a subset of an allowed one included, is asked about whole, so a rule over a combination of columns holds. No decision outlives the statement.

The query is refused when OPA answers `false` for the catalog or for any table. It is also refused when OPA is unreachable, answers an error status, or answers without a boolean `result`. If OPA is down, every query on the virtual schema is refused. The error names each denied table with the columns its request asked about, as Trino's denial names the requested columns, so the list can hold allowed columns too. A request that asked about no column is named with `(no column)`. Example error:

```text
the OPA permission check refuses the query: Exasol user 'LK_OPA_READER', mapped by 'user_mapping' to the Trino user 'lk.opa_reader@lakehouse.test', may not read opa.denied_column (columns id, secret). The policy at opa_policy_uri 'http://opa:8181/v1/data/lakehouse/allow' denies SelectFromColumns on each in the Trino catalog 'lakehouse_authz'
```

### OPA row filters

With `opa_row_filters_uri` set, the adapter asks OPA for the row filters of each table a statement reads, once per table per statement, before it asks `AccessCatalog` and `SelectFromColumns`. The input is the one Trino sends, with no `columns`:

```json
{"input": {
  "context": {"identity": {"user": "alice@corp.net", "groups": []}},
  "action": {"operation": "GetRowFilters", "resource": {"table": {
    "catalogName": "lake_prod", "schemaName": "sales.eu", "tableName": "orders"}}}}}
```

OPA answers a list such as `{"result": [{"expression": "region = 'EU'"}]}`. The adapter applies every expression of the list, combined with `AND`, to the table before any join, as Trino does, and so before any aggregate, `DISTINCT`, `ORDER BY`, or `LIMIT`. In a left outer join, a filter on the NULL-padded table drops that table's rows before the join, so the preserved table keeps all its visible rows. The user sees only the rows the policy keeps. A column that only a row filter reads does not appear in the result. The applied filter is part of the pushdown SQL, so the querying user can read it in the plan that `EXPLAIN VIRTUAL` returns. `{"result": []}`, `{"result": null}`, and `{}` filter nothing, as Trino reads them.

The columns of a row filter join the table's `columns` in its `SelectFromColumns` request, as Trino adds them: under the filter `secret = 'x'`, `SELECT id` asks about `["id", "secret"]` and `SELECT COUNT(*)` about `["secret"]`. A policy that denies a user a column that the user's own row filter reads therefore refuses every query of that user over the table, as Trino does.

A row filter may use only these constructs:

- column references to numeric, string, boolean, date, and timestamp columns, unquoted or in double quotes, matched to the declared columns without regard to letter case
- string, exact numeric, approximate numeric, boolean, `NULL`, `DATE`, and `TIMESTAMP` literals
- `=`, `<>`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, and parentheses
- `IN` and `NOT IN` lists, `BETWEEN` and `NOT BETWEEN`, `IS NULL` and `IS NOT NULL`, `LIKE` and `NOT LIKE` with or without `ESCAPE`
- `+`, `-`, `*`, `/`, `%`, `||`, `CAST`, and `CASE`
- `current_date`, `current_timestamp`, `localtimestamp`, `now()`, and `current_user`, which reads as the mapped Trino user
- the functions `lower`, `upper`, `trim`, `ltrim`, `rtrim`, `length`, `substr`, `substring`, `replace`, `reverse`, `lpad`, `rpad`, `strpos`, `position`, `concat`, `abs`, `mod`, `coalesce`, `nullif`, `if`, `year`, `month`, `day`, `hour`, `minute`, `second`, `EXTRACT`, `date_add`, `date_diff`, and `date_trunc`
- `INTERVAL 'n' unit` added to or subtracted from a date or timestamp, for a whole number of days, hours, or minutes

The adapter applies the Exasol form of each construct, such as `ADD_DAYS(joined, 1)` for `joined + INTERVAL '1' DAY` and `INSTR(s, t)` for `strpos(s, t)`. `CAST` accepts `varchar`, `tinyint`, `smallint`, `integer`, `bigint`, `decimal(p,s)`, `real`, `double`, `boolean`, `date`, and `timestamp`. A `TIMESTAMP` literal may carry `UTC` or a fixed offset such as `+09:00`, and then reads as its UTC wall clock.

The operands of one comparison, `IN`, `BETWEEN`, `CASE`, or `coalesce` must be all numeric, all string, all boolean, or all date and timestamp, and each function argument must have the kind Trino takes. Only a mismatch the adapter can prove refuses the query. An operand whose type it cannot prove, such as `coalesce(joined, seen)` over a date and a timestamp, passes the check, and the filter then runs or fails the query. Any construct outside the list refuses every query over the table, such as `split_part`, `regexp_like`, `TRY_CAST`, `ILIKE`, a subquery, an interval of seconds, months, or years, or a `TIMESTAMP` literal with a named time zone. So does a name that matches no declared column or two of them. The error names the Exasol user, the table, and the construct or column at fault, never the whole filter. Keep the filters of a policy inside this list.

A row filter runs as a `WHERE` clause on the virtual schema would, so the differences from native Exasol in [semantic-differences.md](semantic-differences.md) apply to it too. A stored empty string or NaN reads as NULL, so `region IS NULL` also keeps the rows that store `''`, which Trino would not keep, and the literal `''` reads as NULL. `/` of two integers keeps its fraction, so `id / 2 = 0` keeps only the row with `id` 0, and `current_date` takes the date of the session's time zone. `||` and `concat` skip a NULL operand instead of returning NULL, so a filter over a concatenation can keep rows that Trino drops. `date_diff` with `hour`, `minute`, or `second` returns a fractional count, and with `day` counts calendar days between two timestamps. `date_trunc('week', x)` starts the week on the session's first day of the week, Sunday by default. `second(x)` keeps the fraction of the second. `CAST(x AS varchar(n))` of a longer value keeps the whole value, as described in [CAST of text to a shorter VARCHAR](semantic-differences.md#cast-of-text-to-a-shorter-varchar), where Trino truncates it. In a `LIKE` without `ESCAPE`, a backslash escapes the next character, as described in [LIKE under a changed DEFAULT_LIKE_ESCAPE_CHARACTER](semantic-differences.md#like-under-a-changed-default_like_escape_character), so `'a%c' LIKE 'a\%c'` is true, where Trino reads the backslash as a plain character. `CAST(x AS varchar)` writes a boolean as `TRUE` and a double such as `1.5E0` as `1.5`, where Trino writes `true` and `1.5E0`.

An element may set `identity`, under which Trino checks the filter's columns. The adapter applies an element whose `identity` is absent, `null`, or the mapped Trino user, and refuses the query for any other identity.

A query is refused when the row-filter address is unreachable, answers an error status, or answers a body that is not one of the shapes above. If the address is down, every query on the virtual schema is refused.

After install, and after every change of the policy, query a filtered table as a user whose filter you know and confirm that only the expected rows return.

### Limits of the OPA check

The limits in [What the check does not enforce](#what-the-check-does-not-enforce) and [Editing the policy](#editing-the-policy) hold here too. In addition:

- **The check sees only the columns Exasol pushes.** In `SELECT id FROM (SELECT id, secret FROM t)`, Exasol pushes only `id`, so the query runs where the policy denies `secret`. A clause of the subquery that reads `secret`, such as `WHERE secret IS NOT NULL`, is pushed and refused.
- **A virtual schema without `SELECTLIST_PROJECTION` asks about every column.** When `EXCLUDED_CAPABILITIES` withdraws it, Exasol pushes no select list, so `SELECT id FROM t` asks about every column of `t` and is refused where the policy denies one of them.
- **Column masks are not applied.** A user whom OPA allows a column sees every value of it, also where Trino would mask it. Without `opa_row_filters_uri`, the user also sees every row.
- **Group rules do not apply.** The adapter sends an empty `groups` list, so a rule that allows by group refuses the user, and a rule that denies by group is skipped. The input also carries no `softwareStack` and no `queryId`.
- **A renamed source column needs a refresh.** The adapter sends the column names of the last create or refresh, so a rule on the new name does not match. Run `ALTER VIRTUAL SCHEMA <vs> REFRESH` after a rename.
- **Plain HTTP is accepted.** With an `http` address the catalog's bearer token travels unencrypted, and anyone who can forge the answer can allow a read. Use `https` outside a trusted network.
- **`opa_policy_uri` alone checks nothing.** Without `"permission_check": "OPA_TRINO"` the adapter ignores `opa_policy_uri`, `opa_row_filters_uri`, and `opa_trino_catalog` and reports no error.

## Sealed vended-credential envelope

A vended credential has no CONNECTION name to reference. It travels as AES-256-GCM ciphertext (HKDF-SHA256 key from the CONNECTION password, fresh 96-bit nonce). Vending without key material is refused at plan time.

An assumed-role CONNECTION's session credentials travel sealed in the same envelope, like vended ones. The base key pair that signs `AssumeRole` never enters the scan spec.

## File-table URLs

A [file table](file-tables.md)'s `FILE_URL` is a scoped exception to the sealed envelope. The scan signs it at query time and returns it only as a query result value, never in the scan plan, the pushdown SQL, an error, or the scan's debug output. Whoever holds a `FILE_URL` can read the file until it expires, also outside Exasol, so treat query results that hold it like the files themselves.

- On S3-compatible storage it is a SigV4 presigned `GET` URL for one object. It carries the access key ID, and a session's token, in plaintext, never the secret key. It is signed for one hour, and the storage refuses it earlier once a vended or assumed-role session expires.
- On ADLS Gen2 with the CONNECTION's `account_key` it is a read-only SAS URL for one blob, signed for one hour.

The Lakekeeper and OPA permission checks decide a file table before the scan signs any URL, so a user they refuse receives no `FILE_URL`. An OPA row filter limits which URLs the scan signs.

## AWS Glue credentials and Lake Formation

The Glue kind (`CATALOG_KIND = 'GLUE'`) reads with the IAM credentials of the CONNECTION. The same `access_key`, `secret_key`, and optional `session_token` sign the Glue requests and read S3. When the CONNECTION names `aws_assume_role_arn`, the role's session replaces them for both, and the scan spec carries the session sealed. The adapter reads no credential from the environment, a profile file, or instance metadata. Without a role, the scan spec carries the CONNECTION name, never a credential value.

The adapter evaluates no Lake Formation grant. It uses no Lake Formation credential vending. The Glue kind rejects `use_vended_credentials`. A querying user sees every table, partition, and object that the IAM policy of the CONNECTION's credentials, or of its assumed role, allows. Lake Formation column filters, row filters, and cell filters do not apply. Grant the credentials only the IAM actions that the [Glue section of Catalogs](catalogs.md#aws-glue-data-catalog-catalog_kind--glue) lists.

A `warehouse` that names another account's `CatalogId` is untested (#TBD). To read another account's catalog, assume a role in that account.

## Proxy credentials

A proxy URL in a script's `%env` line may carry a user name and password. Error messages name the proxy without them. Anyone who can read the script source, such as through `EXA_ALL_SCRIPTS`, can read them. See [Proxy](install.md#proxy).

## Rotation

Every query re-resolves the CONNECTION, with no cache and no restart. Rotate with `ALTER CONNECTION`, which keeps the grants. `CREATE OR REPLACE CONNECTION` drops them. A sealed envelope of an in-flight vended query fails the AEAD open, so rotate when no vended query is in flight.
