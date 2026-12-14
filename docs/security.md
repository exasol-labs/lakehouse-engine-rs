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

Readers still need only the reader grants, not membership in the role. Every member of the role acts as the owner, so it can [bypass the adapter](#who-can-bypass-the-adapter) and turn off the [Lakekeeper permission check](#lakekeeper-permission-check). Grant the role only to administrators.

### Export grants

A user who runs `EXPORT ... INTO SCRIPT <schema>.LAKEHOUSE_EXPORT` (see [Export](export.md)) holds the export role, not the engine role. The installer prints the role's statements in its next-step template only when you pass `--with-export`, and runs none of them, because it runs before any CONNECTION exists. Create the CONNECTION, run the statements as a DBA, then grant the role to each exporting user:

```sql
CREATE ROLE LAKEHOUSE_EXPORT_ROLE_<schema>;
GRANT EXPORT TO LAKEHOUSE_EXPORT_ROLE_<schema>;
GRANT EXECUTE ON SCRIPT <schema>.LAKEHOUSE_EXPORT TO LAKEHOUSE_EXPORT_ROLE_<schema>;
GRANT ACCESS ON CONNECTION <conn> FOR SCRIPT <schema>.LAKEHOUSE_EXPORT TO LAKEHOUSE_EXPORT_ROLE_<schema>;

GRANT LAKEHOUSE_EXPORT_ROLE_<schema> TO <user>;
```

The export names the CONNECTION in a `WITH CATALOG_CONNECTION` option, never in an `AT` clause, so the role needs no `CONNECTION` privilege. The script-scoped `ACCESS` grant alone decides who exports through which CONNECTION. Grant the role only to users who may use the CONNECTION's credentials.

The export acts as the CONNECTION's catalog identity and writes with its storage credentials, not as the exporting user. The [Lakekeeper permission check](#lakekeeper-permission-check) does not apply to exports, so an exporting user can create a table anywhere that identity may create one, and append rows to any table that identity may write, including tables that other engines created.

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

A user who submits a scan plan directly, instead of querying the virtual schema, bypasses every check the adapter makes, including the [Lakekeeper permission check](#lakekeeper-permission-check). That user can also edit the plan. Running a plan needs both:

- `EXECUTE` on `LAKEHOUSE_SCAN`.
- `ACCESS` on the CONNECTION for `LAKEHOUSE_SCAN`.

The virtual schema's owner holds both, and so does every member of a role that owns it. A reader with only the [reader grants](#reader-grants) holds neither, and Exasol refuses its plan with `insufficient privileges for calling script`. Grant these privileges only to users who may read every table the CONNECTION can read.

### Who can bypass the export script

A holder of the [export role](#export-grants) can call `LAKEHOUSE_EXPORT` directly in a `SELECT`, with a forged writer spec and any rows. That call runs the writer and skips every check the export call makes: the options, the writer count, and `SINGLE_COMMIT`. The writer therefore treats its writer spec as untrusted input. Such a call can carry its own `allow_http`, so it can send requests over plain HTTP without the statement's `ALLOW_HTTP`.

Grant the export role only to users who may write any rows into any table through the CONNECTION.

## Lakekeeper permission check

When the CONNECTION payload of a virtual schema sets `"permission_check": "LAKEKEEPER"`, the adapter maps the querying Exasol user to a Lakekeeper principal through the payload's `user_mapping` and refuses a query over any table that principal may not read. The check runs when the adapter plans a query, so it covers `SELECT` and `EXPLAIN VIRTUAL`. Creating, refreshing, or altering a virtual schema lists tables as the CONNECTION's identity and checks no user.

A user who can [bypass the adapter](#who-can-bypass-the-adapter) bypasses this check too, because the adapter never plans that user's scan and Lakekeeper is never asked.

### Setup

The check needs the Iceberg REST catalog kind, a catalog URI that ends in `/catalog` (a gateway that rewrites paths is not supported), and a Lakekeeper server with an authorization backend such as OpenFGA. Every other catalog kind fails with `permission_check = 'LAKEKEEPER' requires the Iceberg REST catalog kind`.

Grant the CONNECTION's identity `manage_grants` on the warehouse or on the namespace. Lakekeeper answers a check for another identity only when the caller holds `can_read_assignments` on each checked table. Without that grant, every query fails with 403 `CannotInspectPermissions`. The same grant lets the identity manage grants, so the CONNECTION's client secret is a grant-administration credential.

Add both fields to the CONNECTION payload of the [Lakekeeper recipe](catalogs.md#lakekeeper-oidc-via-keycloak--seaweedfs). A template of several lines is written with `\n` escapes, and a double quote inside it as `\"`, because the payload is JSON:

```sql
CREATE OR REPLACE CONNECTION LAKEHOUSE_CATALOG_CREDS
  TO 'http://lakekeeper:8181/catalog'
  USER ''
  IDENTIFIED BY '{
    "warehouse":         "lakehouse_static",
    "client_id":         "lakehouse",
    "client_secret":     "<secret>",
    "oauth2_server_uri": "http://keycloak:8080/realms/iceberg/protocol/openid-connect/token",
    "endpoint":          "http://seaweedfs:8333",
    "region":            "us-east-1",
    "access_key":        "lhadmin",
    "secret_key":        "lhadminsecret123",
    "path_style":        true,
    "permission_check":  "LAKEKEEPER",
    "user_mapping":      "{% if user == \"ETL_SVC\" %}\n  oidc~6f1c0d2e-58b4-4c39-9a8f-2b1e7d4c0a91\n{% else %}\n  oidc~{{ user|lower }}@corp.net\n{% endif %}"
  }';
```

The adapter reads the policy with the CONNECTION on every create, refresh, and `SET`, and once per statement for its queries, so an `ALTER CONNECTION` applies from the next statement.

Grant each table in Lakekeeper to the principal that `user_mapping` produces for the Exasol user. Lakekeeper accepts a grant to a principal that has never logged in. A Lakekeeper server started with `LAKEKEEPER__OPENID_SUBJECT_CLAIM=preferred_username` builds the Lakekeeper user id from the token's `preferred_username` claim, so a mapping can reproduce a user name instead of an opaque subject.

### user_mapping

`user_mapping` is a Jinja-syntax template with one variable, `user`. The adapter renders it with MiniJinja, so the template can use MiniJinja's built-in filters and tests, such as `lower`, `replace`, and `startingwith`. Exasol reports an undelimited user name in uppercase, so `ALICE` is the value for `alice`. The trimmed output is the Lakekeeper user id. For an OIDC login that id is `oidc~<subject>`, where the subject comes from the token's `oid` claim, then its `sub` claim. The adapter assumes no id format.

- `oidc~{{ user|lower|replace("_", ".") }}@corp.net` maps `ALICE_COOPER` to `oidc~alice.cooper@corp.net`.
- `oidc~{% if user is startingwith("BI_") %}svc-reporting{% else %}{{ user|lower }}{% endif %}@corp.net` maps `BI_TABLEAU` and `BI_POWERBI` to the one principal `oidc~svc-reporting@corp.net`.

The adapter refuses a query when the request names no user, when the template fails to render, or when the id is empty or holds a whitespace or control character. It refuses the user before it assumes an AWS IAM role or sends any catalog request. A `permission_check` or `user_mapping` value that is not a JSON string, and a template that does not compile, reject create, refresh, `SET`, and every query through the CONNECTION. The adapter trusts the template author and checks neither the uniqueness nor the owner of a principal.

### What the check enforces

A user can query a table only if Lakekeeper allows the mapped principal to read it. This holds for every query shape, including aggregates, filters, and joins. Each table in a join counts separately, so a join succeeds only when the user may read both tables.

The adapter asks Lakekeeper before the statement first reads a table. Exasol sends each UNION ALL branch, CTE reference, and subquery as its own pushdown request, and each request checks, in one batch, the tables that no earlier request of the statement checked. If the user may not read one or more of those tables, the whole query is refused, and the error names each table of that request the user may not read and no other. A statement whose branches read different forbidden tables is refused at the first such branch that Exasol plans, so its error names only that branch's tables. Lakekeeper reports a missing table as denied, so the error cannot tell a missing table from a forbidden one. Example error for a join without grants:

```text
the Lakekeeper permission check refuses the query: Exasol user 'LK_PERM_JOINONE', mapped by 'user_mapping' to the Lakekeeper principal 'oidc~lk.joinone@lakehouse.test', may not read e2e_lakehouse.fact_orders, e2e_lakehouse.dim_customer. Lakekeeper denies read_data on each, or the table does not exist. Only a Lakekeeper grant that names the principal 'oidc~lk.joinone@lakehouse.test' lets this user read a table
```

If Lakekeeper is unreachable or does not answer within 30 seconds, retries included, every query on the virtual schema is refused.

### What the check does not enforce

- **Table listing.** Every user who may query the virtual schema sees all table names, column names, and column types, including those of tables the user cannot read. Querying such a table is refused.
- **Storage access.** Data is read with the CONNECTION's storage credentials, including credentials that Lakekeeper vends, and these are not scoped to the querying user. The check is enforced by the adapter, not by the catalog or the storage layer.
- **Users who can bypass the adapter.** The virtual schema's owner, every member of an owning role, and every other user listed in [Who can bypass the adapter](#who-can-bypass-the-adapter) can run a scan plan without the check. A reader with only the reader grants cannot obtain a scan plan for a table it may not read, or run one captured by another user.
- **Exports.** An export writes as the CONNECTION's catalog identity and checks no user. See [Export grants](#export-grants).
- **Changing the policy.** Only a user who may alter the CONNECTION can remove `permission_check` or change `user_mapping`. Either change turns the check off, or changes the principal, for every user of the virtual schema. A user with `ALTER` on the virtual schema but no privilege on the CONNECTION gets `insufficient privileges for altering connection`, and its `SET` and `REFRESH` leave the check on.
- **Another CONNECTION.** A user with `ALTER` on the virtual schema can point `CATALOG_CONNECTION` at another CONNECTION that the adapter can read. The check holds only if the virtual schema's owner holds `ACCESS` on no CONNECTION without `permission_check`.

### Editing the policy

- `ALTER CONNECTION` replaces the whole payload, so an edit of `user_mapping` resends every secret, and every secret rotation rewrites the policy.
- Exasol stores the payload without checking it, so a broken policy edit fails the next statement through the CONNECTION, not the `ALTER CONNECTION`.

### Out of scope

The check does not provide row-level or column-level authorization, which need a policy engine. It does not cover other catalog kinds, and it does not scope storage credentials per user.

## Sealed vended-credential envelope

A vended credential has no CONNECTION name to reference. It travels as AES-256-GCM ciphertext (HKDF-SHA256 key from the CONNECTION password, fresh 96-bit nonce). Vending without key material is refused at plan time.

An assumed-role CONNECTION's session credentials travel sealed in the same envelope, like vended ones. The base key pair that signs `AssumeRole` never enters the scan spec.

## AWS Glue credentials and Lake Formation

The Glue kind (`CATALOG_KIND = 'GLUE'`) reads with the IAM credentials of the CONNECTION. The same `access_key`, `secret_key`, and optional `session_token` sign the Glue requests and read S3. When the CONNECTION names `aws_assume_role_arn`, the role's session replaces them for both, and the scan spec carries the session sealed. The adapter reads no credential from the environment, a profile file, or instance metadata. Without a role, the scan spec carries the CONNECTION name, never a credential value.

The adapter evaluates no Lake Formation grant. It uses no Lake Formation credential vending. The Glue kind rejects `use_vended_credentials`. A querying user sees every table, partition, and object that the IAM policy of the CONNECTION's credentials, or of its assumed role, allows. Lake Formation column filters, row filters, and cell filters do not apply. Grant the credentials only the IAM actions that the [Glue section of Catalogs](catalogs.md#aws-glue-data-catalog-catalog_kind--glue) lists.

A `warehouse` that names another account's `CatalogId` is untested (#TBD). To read another account's catalog, assume a role in that account.

## Proxy credentials

A proxy URL in a script's `%env` line may carry a user name and password. Error messages name the proxy without them. Anyone who can read the script source, such as through `EXA_ALL_SCRIPTS`, can read them. See [Proxy](install.md#proxy).

## Rotation

Every query re-resolves the CONNECTION, with no cache and no restart. Rotate with `ALTER CONNECTION`, which keeps the grants. `CREATE OR REPLACE CONNECTION` drops them. A sealed envelope of an in-flight vended query fails the AEAD open, so rotate when no vended query is in flight.
