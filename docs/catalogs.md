[lakehouse-engine](../README.md) › [Docs](index.md) › Catalogs

---

# Catalogs

The adapter reaches a catalog through one of five catalog kinds, selected by the VS property `CATALOG_KIND`:

- An **Iceberg REST catalog** for Iceberg tables. This is the default. Select it by leaving `CATALOG_KIND` absent. The literal `'ICEBERG_REST'` is not a recognized value.
- A **Lakekeeper catalog** (`CATALOG_KIND = 'LAKEKEEPER'`) for Iceberg tables plus Lakekeeper's Delta and Parquet generic tables, and every other generic table as a [file table](file-tables.md) with one row per file. See [Lakekeeper generic tables](#lakekeeper-generic-tables-catalog_kind--lakekeeper).
- A **native Unity Catalog** (`CATALOG_KIND = 'UNITY_CATALOG'`) for Delta and Parquet tables.
- The **AWS Glue Data Catalog** (`CATALOG_KIND = 'GLUE'`) for Iceberg and Hive Parquet tables.
- **Direct storage** (`CATALOG_KIND = 'DIRECT_STORAGE'`) for raw Parquet files with no catalog.

Each catalog kind has its own client. Within the Iceberg REST kind, every backend is the SAME client; the backends differ only by the auth mode that you turn on in the CONNECTION password JSON. Three Iceberg REST auth modes exist:

- no auth, for a local stack
- AWS SigV4, for the Glue Iceberg REST endpoint
- a static bearer token or OAuth2 client credentials, for a generic secured REST catalog

Lakekeeper is a concrete instance of the last mode. The native Unity Catalog kind reuses the same
`token` / `client_id`+`client_secret` catalog-auth fields (Databricks OAuth machine-to-machine, in
that case) but never SigV4 — see [Unity Catalog](#unity-catalog-delta-and-parquet-tables) below.

Find the row that matches your catalog. Then copy its recipe.

## What is supported today

| Catalog | Catalog kind | Auth mode | Status |
|---|---|---|---|
| [Local / generic Iceberg REST (no auth)](#local--generic-iceberg-rest-no-auth) | Iceberg REST | none | Supported |
| [AWS Glue Iceberg REST](#aws-glue-iceberg-rest-sigv4) | Iceberg REST | SigV4 | Supported |
| [AWS Glue Data Catalog (Iceberg and Hive Parquet tables)](#aws-glue-data-catalog-catalog_kind--glue) | Glue | SigV4 with static IAM credentials or an assumed IAM role | Supported |
| [Generic REST with token / OAuth2](#generic-rest-with-static-token-or-oauth2) | Iceberg REST | bearer token or OAuth2 | Supported |
| [Lakekeeper](#lakekeeper-oidc-via-keycloak--seaweedfs) | Iceberg REST | OAuth2 client-credentials (OIDC) | Supported |
| [Lakekeeper with generic tables](#lakekeeper-generic-tables-catalog_kind--lakekeeper) | Lakekeeper | OAuth2 client-credentials (OIDC) | Supported |
| [Unity Catalog (Delta and Parquet tables)](#unity-catalog-delta-and-parquet-tables) | Unity Catalog | none, PAT, or Databricks OAuth M2M | Supported |
| [Direct storage (raw Parquet, no catalog)](#direct-storage-raw-parquet-no-catalog) | Direct storage | none (storage credentials only) | Supported |

Iceberg tables are read with their deletes applied: Parquet positional-delete files and
format-version-3 deletion vectors. A query on a table that needs equality deletes, or that holds
ORC or Avro data or delete files, fails with an error naming the mechanism.

An Iceberg format-version-3 `unknown` column reads as an all-NULL `VARCHAR(2000000)` column. After
the source promotes it to another type, run `ALTER VIRTUAL SCHEMA ... REFRESH`: the column then
declares its new type, rows from files written before the promotion read NULL, and later rows read
their stored values. Until the `REFRESH`, a query fails when it reads a file written after the
promotion of the column to a non-text type, with an error naming the column and both types.

The steps here cover only the catalog CONNECTION and the Virtual Schema. They are the
[Point the VS at your data](install.md#point-the-vs-at-your-data) step of [Install](install.md).
First copy the `.so` to BucketFS and create the scripts.

## Connection fields

The catalog URI goes in the `TO` clause of the CONNECTION. Every credential field and behavior field goes in the `IDENTIFIED BY` JSON password object. The field set is identical for all backends. Only the values and a few flags change.

| JSON field | Required | Meaning |
|---|---|---|
| `warehouse` | yes under `ICEBERG_REST`; optional under `GLUE`; not used under `UNITY_CATALOG` | Catalog routing identifier — an AWS account id under Glue, a warehouse **name** under Lakekeeper, or whatever identifier a generic Iceberg REST catalog registered — never read as a storage location, so a URI-shaped value (as the bundled `iceberg-rest`/MinIO stack below uses) is still only an identifier. A native Unity Catalog is addressed by `catalog.schema.table` instead, so this field is not required (or read) under `CATALOG_KIND = 'UNITY_CATALOG'`. Under `CATALOG_KIND = 'GLUE'` it is the optional Glue `CatalogId` (an AWS account id) |
| `endpoint` | yes, unless `use_sigv4` or vended credentials | S3 endpoint URL |
| `region` | yes, unless `use_sigv4` and the address is a standard AWS Glue endpoint (`https://glue.<region>.amazonaws.com`), or vended credentials | S3 region — also the SigV4 signing region unless a standard Glue endpoint supplies its own; state it whenever a scan reads with static S3 keys. Under vended credentials, an omitted region comes from the catalog, else from S3, which the adapter asks for the bucket's region; the cluster must then also reach `<bucket>.s3.amazonaws.com`, or `s3.amazonaws.com` for a bucket name with dots |
| `access_key` | yes, unless `use_sigv4`, vended credentials, or a public bucket under `DIRECT_STORAGE` | S3 access key |
| `secret_key` | yes, unless `use_sigv4`, vended credentials, or a public bucket under `DIRECT_STORAGE` | S3 secret key |
| `session_token` | no | STS session token |
| `aws_assume_role_arn` | no | IAM role to assume; see [Assuming an AWS IAM role](#assuming-an-aws-iam-role) |
| `aws_external_id` | no; requires `aws_assume_role_arn` | `ExternalId` for a role whose trust policy requires one |
| `aws_sts_endpoint` | no; requires `aws_assume_role_arn` | STS endpoint override; see [Assuming an AWS IAM role](#assuming-an-aws-iam-role) |
| `path_style` | required if `endpoint` is set and vending is off; otherwise no, default `false`. `true` needs `endpoint` when vending is off | Path-style S3 addressing: `true` for SeaweedFS or Ceph, `false` for real AWS S3 (virtual-hosted, the default) |
| `use_sigv4` | no, default `false`; implied under `GLUE` | SigV4-sign the catalog REST requests (AWS Glue). The `GLUE` kind always signs, and it rejects `false` |
| `use_vended_credentials` | no, default `false`; rejected under `GLUE` | Request short-lived S3 credentials from the `load_table` call of the catalog (Glue Iceberg REST, Lakekeeper) |
| `token` | no; rejected under `GLUE` | Static bearer token for generic REST catalog auth |
| `client_id` | no; rejected under `GLUE` | OAuth2 client id. Must appear together with `client_secret` |
| `client_secret` | no; rejected under `GLUE` | OAuth2 client secret. Must appear together with `client_id` |
| `oauth2_server_uri` | no; rejected under `GLUE` | OAuth2 token endpoint override |
| `scope` | no; rejected under `GLUE` | OAuth2 scope string |
| `permission_check` | no | `LAKEKEEPER` turns on the [Lakekeeper permission check](security.md#lakekeeper-permission-check), and `OPA_TRINO` the [OPA permission check](security.md#opa-permission-check), in any letter case. An [export](export.md#permission-check) applies `LAKEKEEPER` and refuses `OPA_TRINO` |
| `user_mapping` | with `permission_check` | The template that maps the querying or exporting Exasol user to a Lakekeeper principal or a Trino user; see [user_mapping](security.md#user_mapping) |
| `opa_policy_uri` | with `permission_check` set to `OPA_TRINO`; otherwise ignored | The address of the OPA decision that Trino uses, an absolute `http` or `https` URL without user information |
| `opa_row_filters_uri` | no; ignored unless `permission_check` is `OPA_TRINO` | The address of the OPA row-filter decision that Trino uses, an absolute `http` or `https` URL without user information. Turns on the [OPA row filters](security.md#opa-row-filters) |
| `opa_trino_catalog` | no, default `warehouse` | The Trino catalog name that the OPA policy knows the warehouse by. A wrong name can allow every table; see [OPA setup](security.md#opa-setup) |

The field names are a closed set, the same under every catalog kind. The adapter and the export refuse a CONNECTION whose password holds any other field name, with one error that names each unknown field and, for a close misspelling, the nearest known name: `unknown field 'Warehouse' (did you mean 'warehouse'?)`. Field names are case-sensitive. The error names no field value.

**Mutual exclusivity:** you cannot combine `use_sigv4` with `token`, `client_id`, or `client_secret`. The adapter rejects a CONNECTION that sets both. SigV4 signs the catalog requests itself. A separate catalog token or OAuth2 flow conflicts with it. `use_sigv4` is rejected outright under `CATALOG_KIND = 'UNITY_CATALOG'` — a native Unity Catalog authenticates with a bearer token or Databricks OAuth, never AWS SigV4.

With `CATALOG_KIND` absent (Iceberg REST, the default), `warehouse` is always required. If you turn `use_sigv4` on, `access_key` and `secret_key` become required, and `region` becomes required too unless the CONNECTION's address is a standard, commercial AWS Glue endpoint of the form `https://glue.<region>.amazonaws.com` — such an endpoint supplies its own SigV4 signing region. These fields sign the catalog request, and `endpoint` stays optional. `region` also places the S3 store independently of whatever region signs the catalog request, so state it whenever a scan reads data with static S3 keys, even against a standard Glue endpoint. If you turn `use_vended_credentials` on without SigV4, you can omit all static S3 fields. The catalog then vends short-lived credentials from `load_table`. Under `CATALOG_KIND = 'UNITY_CATALOG'`, the same static-vs-vended S3 field choice applies, but `warehouse` is never required.

An unstated `path_style` resolves to `false` on a non-vended CONNECTION, which discards `endpoint` and derives a virtual-hosted AWS host from `region` instead. If you configure a non-vended `endpoint` (SeaweedFS, Ceph, or any other self-hosted S3-compatible store), you must state `path_style` explicitly — the adapter rejects a CONNECTION that sets `endpoint` without it. The reverse holds too: a non-vended CONNECTION that sets `path_style` to `true` needs an `endpoint`. On a vended CONNECTION (`use_vended_credentials` on, or a catalog that vends storage credentials automatically), a stated `path_style` wins over the value the catalog response vends; omit the field there to keep the vended value.

Credential values never appear in error messages, logs, or debug output. The per-query scan spec carries a REFERENCE to the CONNECTION (its name) for a static credential, and an AES-GCM-sealed envelope for a vended one — no credential value travels in the scan spec itself. The adapter never stores them in Virtual Schema properties. See [Security](security.md) for the CONNECTION-access privilege model this relies on, and for exactly what a `SELECT`-only Virtual Schema user can and cannot read back.

The Virtual Schema then names the CONNECTION. [Install: Point the VS at your data](install.md#point-the-vs-at-your-data) and [Tuning](tuning.md) document its properties: `CATALOG_KIND`, `NAMESPACE`, `ALLOW_HTTP`, and the tuning properties. This page repeats only the properties that every recipe needs.

### Assuming an AWS IAM role

A CONNECTION can name an AWS IAM role instead of using its static key pair directly. Set
`aws_assume_role_arn` to the role ARN; `access_key` and `secret_key` (plus `session_token`, if
stated) remain required as the **base identity** that signs the STS `AssumeRole` call — the adapter
reads no ambient AWS credential (no environment variable, instance profile, or web-identity token)
for this. `aws_external_id` and `aws_sts_endpoint` are each accepted only alongside
`aws_assume_role_arn`; stating either one without a role is a rejected CONNECTION naming the field.

The session credentials `AssumeRole` returns then replace `access_key`, `secret_key`, and
`session_token` everywhere those fields are read: they sign SigV4 catalog requests (Glue Iceberg REST
and the native `CATALOG_KIND = 'GLUE'`), and they
are the storage credential for non-vended S3 access. A role leaves credential vending unchanged —
with `use_vended_credentials` on, storage is still resolved by vending (the `load_table` response
under Iceberg REST, or Unity Catalog temporary table credentials under `CATALOG_KIND =
'UNITY_CATALOG'`), exactly as for the same CONNECTION without a role; the session credentials sign
only the catalog requests in that case. The adapter sends exactly one `AssumeRole` call per
`CREATE`, `REFRESH`, or `SET PROPERTIES` request, and one per statement and virtual schema for
pushdown, whatever the shard count. It does not renew the session mid-query; the STS session lasts a fixed
3600 seconds (`DurationSeconds` is not configurable).

**Endpoint and region.** The STS endpoint is `aws_sts_endpoint` when stated, else
`https://sts.<region>.amazonaws.com` for the signing region (the same region
[SigV4 catalog signing](#aws-glue-iceberg-rest-sigv4) resolves — a standard AWS Glue endpoint's own
region, else the stated `region`), else the `us-east-1` regional endpoint when no region
resolves. Sending the `AssumeRole` request to a plaintext `http://` `aws_sts_endpoint` requires
`ALLOW_HTTP = 'true'` on the Virtual Schema, because the response carries the session secret — it is
otherwise a rejected CONNECTION. A **China-region** deployment must state `aws_sts_endpoint`
explicitly: AWS's China STS endpoints live under `.amazonaws.com.cn`, which the default resolution
does not construct.

For local testing, the STS endpoint MUST evaluate `RoleArn`. The bundled SeaweedFS stack does. It does not enforce `aws_external_id`, which needs real AWS STS.

```sql
CREATE CONNECTION LAKEHOUSE_CATALOG_CREDS
  TO 'https://glue.us-east-1.amazonaws.com/iceberg'
  USER ''
  IDENTIFIED BY '{
    "warehouse":           "123456789012",
    "region":              "us-east-1",
    "access_key":          "AKIA...",
    "secret_key":          "...",
    "use_sigv4":           true,
    "aws_assume_role_arn": "arn:aws:iam::123456789012:role/lakehouse-role",
    "aws_external_id":     "..."
  }';

CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'LAKEHOUSE_CATALOG_CREDS'
  NAMESPACE          = 'default';
```

`access_key` and `secret_key` above are the base identity's own key pair — the one that holds only
`sts:AssumeRole` permission on the named role — not the role's credentials. `aws_external_id` is
optional; omit it for a role whose trust policy requires none. `region` is stated explicitly, as
every recipe on this page recommends, since it also places the S3 store independently of whatever
region signs the catalog request.

## Local / generic Iceberg REST (no auth)

Use this recipe for the bundled Docker stack or any plain, unauthenticated Iceberg REST catalog. It uses static S3 credentials, `path_style: true` for SeaweedFS, and no catalog auth.

```sql
CREATE CONNECTION LAKEHOUSE_CATALOG_CREDS
  TO 'http://iceberg-rest:8181'
  USER ''
  IDENTIFIED BY '{
    "warehouse":  "s3://warehouse/",
    "endpoint":   "http://seaweedfs:8333",
    "region":     "us-east-1",
    "access_key": "lhadmin",
    "secret_key": "lhadminsecret123",
    "path_style": true
  }';

CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'LAKEHOUSE_CATALOG_CREDS'
  NAMESPACE          = 'default'
  ALLOW_HTTP         = 'true';
```

`ALLOW_HTTP = 'true'` is required here because both the catalog and SeaweedFS use plain HTTP. Use internal hostnames (`iceberg-rest`, `seaweedfs`) that resolve from inside the Exasol container. Never use `localhost`.

**What takes effect at `REFRESH`.** This applies to every Iceberg table on this page, the Glue Data
Catalog's included. `CREATE VIRTUAL SCHEMA`, `REFRESH`, and `SET PROPERTIES` record each column's
Iceberg field, with its field id and nullability, in the column's `adapterNotes`. A query plans from
those notes against the table's current snapshot.

- A column renamed at the source keeps reading under its declared name until `REFRESH`, because
  Iceberg identifies a column by its field id.
- A column dropped at the source reads the values older data files store until `REFRESH`.
- A column declared required that the source makes optional fails every query on the table until
  `REFRESH`. The error names the column and `ALTER VIRTUAL SCHEMA ... REFRESH`. A required
  declaration would otherwise let the scan drop rows whose value is NULL.
- A required column is declared `NOT NULL` in Exasol, so `SYS.EXA_ALL_COLUMNS` shows
  `COLUMN_IS_NULLABLE = FALSE` (NULL on Exasol 8.x). A refused column, and a `VARCHAR` or `DOUBLE`
  one, stays nullable, because Exasol reads an empty string and `NaN` as `NULL`. A source change to optional takes
  effect at `REFRESH`.
- A column added at the source stays undeclared until `REFRESH`.
- A filter prunes files through each column's declared field id, bound against the schema of the
  snapshot the query reads. A filter on a renamed column prunes by that column's own bounds. A
  column whose field id the snapshot's schema lacks prunes no file.

**Changing the CONNECTION.** `CREATE VIRTUAL SCHEMA`, `REFRESH`, and `SET PROPERTIES` record the
catalog's REST path prefix, and queries reuse it. After an `ALTER CONNECTION` that points the
CONNECTION at another catalog or warehouse, run `ALTER VIRTUAL SCHEMA ... REFRESH`.

## AWS Glue Iceberg REST (SigV4)

The catalog URI is the Glue Iceberg REST endpoint. `warehouse` is the AWS **account id**, not an `s3://` path. The adapter derives the Glue REST prefix `catalogs/{account-id}` from it automatically. Turn `use_sigv4` on. `access_key` and `secret_key` then become required, and they sign the catalog requests. When the CONNECTION's address is a standard, commercial AWS Glue endpoint of the form `https://glue.<region>.amazonaws.com` — as below — that endpoint supplies its own SigV4 signing region, so `region` may be omitted for signing purposes; any other Glue endpoint (AWS GovCloud, AWS China, FIPS, a VPC interface endpoint, a private or proxy host) still requires a stated `region`. `region` also places the S3 store, independently of whatever region signs the catalog request, so state it whenever a scan reads data with static S3 keys — even against a standard endpoint. Omit `endpoint`. With `path_style: false`, the S3 client derives the standard AWS endpoint from `region`. The account id below is a placeholder, so substitute your own.

```sql
CREATE CONNECTION LAKEHOUSE_CATALOG_CREDS
  TO 'https://glue.us-east-1.amazonaws.com/iceberg'
  USER ''
  IDENTIFIED BY '{
    "warehouse":     "123456789012",
    "region":        "us-east-1",
    "access_key":    "AKIA...",
    "secret_key":    "...",
    "session_token": "...",
    "path_style":    false,
    "use_sigv4":     true
  }';

CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'LAKEHOUSE_CATALOG_CREDS'
  NAMESPACE          = 'default';
```

`session_token` is optional. For a long-lived key pair, remove it. To let the catalog vend short-lived S3 credentials for data access instead of the static pair, add `"use_vended_credentials": true`. The static `access_key` and `secret_key` are still required to sign the first `load_table` call, and `region` is too unless the CONNECTION's address is a standard AWS Glue endpoint, which supplies its own signing region. If you omit `region` against a standard endpoint under vending, the store is placed in the `client.region` Glue vends, else in the region S3 reports for the bucket. `ALLOW_HTTP` is absent because Glue and AWS S3 use HTTPS.

## Generic REST with static token or OAuth2

**Static bearer token.** Supply `token`. S3 access still uses the static key pair. If the catalog vends credentials, omit the S3 fields.

```sql
CREATE CONNECTION LAKEHOUSE_CATALOG_CREDS
  TO '<rest-catalog-uri>'
  USER ''
  IDENTIFIED BY '{
    "warehouse": "<warehouse>",
    "token":     "<bearer-token>"
  }';
```

**OAuth2 client credentials.** Supply `client_id` and `client_secret` together. The adapter rejects one without the other. `oauth2_server_uri` and `scope` are optional overrides.

```sql
CREATE CONNECTION LAKEHOUSE_CATALOG_CREDS
  TO '<rest-catalog-uri>'
  USER ''
  IDENTIFIED BY '{
    "warehouse":         "<warehouse>",
    "client_id":         "<id>",
    "client_secret":     "<secret>",
    "oauth2_server_uri": "<optional>",
    "scope":             "<optional>"
  }';
```

For both modes, create the Virtual Schema the same way:

```sql
CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'LAKEHOUSE_CATALOG_CREDS'
  NAMESPACE          = 'default';
```

If the catalog or its storage uses plain HTTP, add `ALLOW_HTTP = 'true'`. If not, omit this property.

## Lakekeeper (OIDC via Keycloak + SeaweedFS)

[Lakekeeper](https://github.com/lakekeeper/lakekeeper) is a widely used open-source Iceberg REST catalog. It needs no new adapter code and no new CONNECTION field. The adapter reaches it through the same OAuth2 client-credentials fields as the generic recipe above: `client_id`, `client_secret`, and `oauth2_server_uri`. Lakekeeper authenticates against **Keycloak** and uses **SeaweedFS** for S3 storage. Keycloak is the documented reference IdP of Lakekeeper, and any OIDC-compatible IdP works the same way. Two things are specific to Lakekeeper:

- **Base path.** Lakekeeper serves its REST API under the `/catalog` base path, so `TO` must include it, for example `http://lakekeeper:8181/catalog`. The adapter negotiates this base path automatically from the `GET /v1/config?warehouse=` response of the catalog. No other configuration is necessary.
- **Warehouse is a name, not a path.** Lakekeeper supports many warehouses. `warehouse` is the warehouse **name** that you register with the management API of Lakekeeper, for example `lakehouse_static`. It is not an `s3://` location. The `warehouse` field of Glue uses the same shape with an account id.

A virtual schema over Lakekeeper can also refuse queries per Exasol user through the CONNECTION field `"permission_check": "LAKEKEEPER"`, and an [export](export.md#permission-check) through the same CONNECTION refuses a target the user may not write into. See [Lakekeeper permission check](security.md#lakekeeper-permission-check) for setup and its limits. A deployment whose access policy lives in OPA, such as Trino with the Lakekeeper OPA bridge, uses `"permission_check": "OPA_TRINO"` instead. See [OPA permission check](security.md#opa-permission-check).

The adapter supports both credential modes below. They differ only in the Lakekeeper warehouse and the CONNECTION fields that you use.

**Static credentials** (`sts-enabled: false` on the Lakekeeper warehouse). The adapter reads SeaweedFS directly with the static key pair, like any other backend:

```sql
CREATE CONNECTION LAKEHOUSE_CATALOG_CREDS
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
    "path_style":        true
  }';

CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'LAKEHOUSE_CATALOG_CREDS'
  NAMESPACE          = 'default'
  ALLOW_HTTP         = 'true';
```

**Vended (STS/AssumeRole) credentials** (`sts-enabled: true` on the Lakekeeper warehouse). The recipe is the same, with three differences:

- Point `warehouse` at the vended-credential warehouse.
- Add `"use_vended_credentials": true`.
- Remove the static S3 fields `endpoint`, `region`, `access_key`, and `secret_key`.

The adapter then requests short-lived credentials from the `load_table` response of Lakekeeper. In this stack these credentials are SeaweedFS STS AssumeRole credentials, scoped to the bucket of the warehouse.

```sql
CREATE CONNECTION LAKEHOUSE_CATALOG_CREDS
  TO 'http://lakekeeper:8181/catalog'
  USER ''
  IDENTIFIED BY '{
    "warehouse":               "lakehouse_vended",
    "client_id":               "lakehouse",
    "client_secret":           "<secret>",
    "oauth2_server_uri":       "http://keycloak:8080/realms/iceberg/protocol/openid-connect/token",
    "use_vended_credentials": true
  }';
```

Create the Virtual Schema exactly as in the static example above. Use the same `NAMESPACE` and `ALLOW_HTTP`, and name the vended CONNECTION.

### Lakekeeper generic tables (`CATALOG_KIND = 'LAKEKEEPER'`)

Lakekeeper also registers [generic tables](https://docs.lakekeeper.io/docs/latest/generic-tables/): tables that are not Iceberg, each with a format and a base location. With `CATALOG_KIND = 'LAKEKEEPER'`, the virtual schema lists the Iceberg tables of the namespace and its generic tables, in one walk of the namespace and its children. Without the property, the virtual schema reads Iceberg tables only and sends no generic-table request.

```sql
CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'LAKEHOUSE_CATALOG_CREDS'
  CATALOG_KIND       = 'LAKEKEEPER'
  NAMESPACE          = 'default'
  ALLOW_HTTP         = 'true';
```

- **Catalog URI.** `TO` must end in `/catalog`. The adapter reaches the generic-table API at the same address with `/catalog` replaced by `/lakekeeper`. Any other URI fails with `the LAKEKEEPER catalog kind needs a catalog URI ending in '/catalog'`.
- **Credentials.** Generic tables are read with the same storage credential as the Iceberg tables: the one Lakekeeper vends for each table with `"use_vended_credentials": true`, otherwise the CONNECTION's static keys or assumed role.
- **Grant.** The CONNECTION's identity needs `select` on each generic table it exposes, or on the table's namespace or warehouse. Lakekeeper vends a generic table's credentials only to a caller that can read its data. Without the grant, `CREATE`, `REFRESH`, and `SET PROPERTIES` fail with an error that names the table. Grant `select`, or hide the table with `TABLE_EXCLUDE`.
- **Formats.** A `delta` generic table is read as a Delta table at its base location, with its columns and partition columns from the Delta log, and a `parquet` generic table as a Parquet directory, with `MERGE_SCHEMA` and `HIVE_PARTITIONING` applied as under [direct storage](#direct-storage-raw-parquet-no-catalog). The format is matched without regard to case. A generic table of any other format, such as `pdf` or `png`, is a [file table](file-tables.md): one row per file under its base location, with fixed columns and a presigned `FILE_URL`. A generic table that reports no format, or the format `iceberg`, is skipped with `generic table reports no format` or `generic table format 'iceberg' is not readable as a generic table; register it as an Iceberg table`.
- **Comment.** A generic table's `doc` becomes the virtual table's comment.
- **Skipped and failed tables.** A generic table without a format, one of format `iceberg`, a Delta table that needs a protocol the adapter does not support, and a Parquet directory without a data file are [skipped](#unsupported-and-unreadable-tables). Any other problem fails the `CREATE`, `REFRESH`, or `SET PROPERTIES`, for example when Lakekeeper refuses to load the table (HTTP 403), vending is on and no vended credential covers its base location, or its Delta log is missing or corrupt. A file table reads no storage until a query lists it, so a failing storage fails that query, naming the table.
- **Renamed, dropped, or reformatted.** A query reads a generic table in the format Lakekeeper reports when the query runs. A query on a generic table that Lakekeeper no longer holds, that now has a format the adapter cannot read, or that changed between a file table and a Delta or Parquet table, fails and asks for `ALTER VIRTUAL SCHEMA ... REFRESH`.
- **Permission check.** [`"permission_check": "LAKEKEEPER"`](security.md#lakekeeper-permission-check) covers generic tables too: the adapter asks Lakekeeper whether the user may read each generic table, the same as each Iceberg table. With `"permission_check": "OPA_TRINO"` the OPA policy decides generic tables, and the Lakekeeper OPA bridge needs [one more rule](security.md#generic-tables) to allow them.

## Unity Catalog (Delta and Parquet tables)

Set `CATALOG_KIND = 'UNITY_CATALOG'` to reach a **native** Unity Catalog — self-hosted OSS or
Databricks-managed — instead of an Iceberg REST catalog. This is a genuinely different catalog
client, not another Iceberg REST auth mode: it enumerates `catalog.schema` and returns one virtual
table per **base table** (a `MANAGED` or `EXTERNAL` table, or a Databricks shallow clone, whose
`data_source_format` is `DELTA` or `PARQUET`; views and tables in any other format are excluded
and warned). `NAMESPACE` is the `catalog.schema` to
expose, and `warehouse` is not required — a native Unity Catalog is addressed by
`catalog.schema.table`, with no separate warehouse identifier. `TO` is the bare Unity Catalog REST
address; the adapter derives the `/api/2.1/unity-catalog` path itself.

Catalog authentication reuses the generic REST fields above — `token` for a static bearer, or
`client_id`/`client_secret` for OAuth2 client credentials — but never `use_sigv4`, which this kind
rejects. Object storage can be static S3 credentials or `use_vended_credentials`, exactly as the
other recipes.

**Shallow clones.** Databricks vends no storage credential for a shallow clone, so a query on one
fails under `use_vended_credentials`. Read clones with static storage credentials that also cover
the source table's location, where the clone's data files live.

**Parquet tables.** A `PARQUET` table is planned from its catalog entry. Its files supply only the
file list and the partition values. Its storage is resolved exactly as for a Delta table, static or
vended.

- The columns and their types are the catalog's own declaration, read from each column's
  `type_json`. A `struct`, `array`, or `map` column surfaces as JSON `VARCHAR(2000000)`. A `binary`
  column reads as hex (see [Binary columns](#binary-columns)). A `variant` column, or one with no
  readable `type_json`, is refused by name, as for a Delta table.
  Every column is nullable, so a file that lacks a column reads NULL for it.
- The partition columns are the columns the catalog declares with a `partition_index`, in that
  order. Each file's values come from the `key=value` directory segments of its own path, matched
  to a partition column ignoring letter case. A `__HIVE_DEFAULT_PARTITION__` or empty value, or a
  missing segment, reads NULL. A segment naming no partition column is a plain directory. A value
  that the column's type cannot represent fails the query, naming the column, the type, and the value.
- A table with Databricks partition metadata logging enabled is still read from its directories.
  The reader does not consult the partitions that log registers.
- A data file needs the `.parquet` suffix. Every such object under the table's storage location is
  read, at any depth, unless a path segment starts with `_` or `.`. A zero-length object is never
  a data file.
- No Parquet footer is read at plan time. A predicate on a partition column prunes files under the
  column's declared type. String, integer, decimal, float, double, date, timestamp, and boolean
  partition columns compare in their own type, so `year < 10` keeps `year=9` and prunes `year=10`.
  A `LIKE` on a string partition column matches each partition value against its pattern. A partition
  column of any other declared type prunes no file. A literal of another type than the column's, or
  one the type cannot represent exactly, also prunes no file. A predicate on a data column narrows
  the rows returned but not the files read.
- A data-file column binds to the catalog column whose name it matches ignoring letter case. A
  data-file type outside identity and the supported widening set (integer, floating-point, decimal,
  and date widening, a timestamp stored at the same or a coarser unit, and a binary value under a
  `STRING` column) fails every query that reads that column. The error names the column, both
  types, and the table's storage location. A column a file stores with the Parquet `UNKNOWN`
  (all-NULL) type reads as NULL under every catalog type.
- `CREATE VIRTUAL SCHEMA`, `REFRESH`, and `SET PROPERTIES` record the declaration in each column's
  `adapterNotes`. A catalog column change takes effect at the next `REFRESH`.

**Delta tables.** `CREATE VIRTUAL SCHEMA`, `REFRESH`, and `SET PROPERTIES` declare a Delta table's
columns from its Unity Catalog entry alone. They read no Delta log and request no storage
credential. The entry must carry what the Delta log holds:

- Each column's `type_json` is the Delta `StructField` JSON, with its column metadata
  (`delta.columnMapping.physicalName`, `delta.columnMapping.id`, and `delta.typeChanges`).
- The table's `properties` carry `delta.columnMapping.mode` when the log sets it.
- The columns' `partition_index` follows the log's `partitionColumns`.

Databricks keeps its entries so. An OSS Unity Catalog registrant must send them.

- Each column binds by the key its mode selects: the physical name under `name`, the field id under
  `id`, and its own name without column mapping. A filter prunes files through the same key.
- A column that lacks the annotation its mode requires, or carries it malformed, is refused by name.
  A mode value other than `none`, `id`, or `name` refuses every column of the table. Neither fails
  nor skips the table at `CREATE VIRTUAL SCHEMA`.
- A `delta.typeChanges` entry outside the Delta protocol's supported widening list refuses its
  column.
- Every query compares the declaration with the Delta log. A different column-mapping mode or
  different partition columns fail the query, naming the table and the part that disagrees. A
  column declared non-nullable that the log allows NULL in fails the query too. Correct the catalog
  entry, then run `ALTER VIRTUAL SCHEMA ... REFRESH`.
- A column whose `type_json` sets `nullable` to `false` is declared `NOT NULL` in Exasol, so
  `SYS.EXA_ALL_COLUMNS` shows `COLUMN_IS_NULLABLE = FALSE` (NULL on Exasol 8.x). A refused column,
  a `VARCHAR` or `DOUBLE` column, and every Parquet column stay nullable.
- A table with a reader feature the engine does not support is still listed. Every query on it
  fails, naming the feature.
- A `variant` column, shredded or not, and a `struct`, `array`, or `map` column that holds one at
  any depth, are refused by name. A query that reads or emits such a column fails, `SELECT *`
  included, and the table's other columns stay queryable.
- A catalog-managed table (Delta feature `catalogManaged`) reads at the latest version Unity
  Catalog has committed. Its Unity Catalog entry must name the feature in its properties, as
  `delta.feature.catalogManaged` or `delta.feature.catalogOwned-preview`. Otherwise every query on
  it fails.
- A catalog column change takes effect at the next `REFRESH`. Until then, under `name` or `id`
  mode, a column renamed at the source keeps reading under its declared name, and a column dropped
  at the source reads the values older data files store.

> A Databricks-managed Delta table is also reachable through the **Iceberg REST** kind, via its
> UniForm Iceberg metadata — use the AWS Glue or generic-REST recipes above for that route instead.
> The two routes have different correctness dependencies (Iceberg deletes vs. Delta deletion
> vectors); pick one deliberately rather than mixing them for the same table. On that route, a
> Delta table without UniForm is skipped (see [SKIPPED_TABLES](#reading-skipped_tables)).

**Self-hosted / OSS, no catalog auth** (matches the bundled Docker stack, whose Unity Catalog server
has auth disabled and whose Delta files sit in the same SeaweedFS bucket the Iceberg recipes use; the
stack's seed script registers its fixture tables under the `unity.delta_e2e` catalog/schema):

```sql
CREATE CONNECTION UNITY_CATALOG_CREDS
  TO 'http://unitycatalog:8080'
  USER ''
  IDENTIFIED BY '{
    "endpoint":   "http://seaweedfs:8333",
    "region":     "us-east-1",
    "access_key": "lhadmin",
    "secret_key": "lhadminsecret123",
    "path_style": true
  }';

CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'UNITY_CATALOG_CREDS'
  CATALOG_KIND       = 'UNITY_CATALOG'
  NAMESPACE          = 'unity.delta_e2e'
  ALLOW_HTTP         = 'true';
```

**Databricks-managed**, with a personal access token and Databricks-vended storage credentials
(the common case — Databricks Unity Catalog vends short-lived credentials per table rather than
handing out a static key pair). A shallow clone needs static credentials instead (see **Shallow
clones** above):

```sql
CREATE CONNECTION UNITY_CATALOG_CREDS
  TO 'https://<workspace-host>.cloud.databricks.com'
  USER ''
  IDENTIFIED BY '{
    "token":                  "dapi...",
    "use_vended_credentials": true
  }';

CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'UNITY_CATALOG_CREDS'
  CATALOG_KIND       = 'UNITY_CATALOG'
  NAMESPACE          = 'main.sales';
```

To authenticate with a Databricks OAuth machine-to-machine service principal instead of a personal
access token, replace `token` with `client_id` and `client_secret`; the adapter mints and caches the
bearer itself, minting again a minute ahead of its stated expiry, and defaults `oauth2_server_uri`
to `{catalog-uri}/oidc/v1/token` and `scope` to `all-apis` when you omit them.

## AWS Glue Data Catalog (`CATALOG_KIND = 'GLUE'`)

Set `CATALOG_KIND = 'GLUE'` to read the AWS Glue Data Catalog through its native API. The adapter calls `GetTables`, `GetTable`, `GetPartitions`, and `GetColumnStatisticsForTable`. It does not use the Glue Iceberg REST endpoint. One Glue database is one virtual schema. The kind reads Iceberg tables and Hive Parquet tables.

The [AWS Glue Iceberg REST](#aws-glue-iceberg-rest-sigv4) recipe above is a different route. It reads Iceberg tables only. A CONNECTION that addresses the Glue Iceberg REST endpoint resolves the Iceberg REST kind unless `CATALOG_KIND = 'GLUE'` is set.

**CONNECTION shape.** `TO` is the Glue endpoint. A standard `https://glue.<region>.amazonaws.com` address supplies the SigV4 signing region. Any other address needs a stated `region`. The password carries static IAM credentials. The same `access_key`, `secret_key`, and optional `session_token` sign the Glue requests and read S3. With `aws_assume_role_arn`, the role's session replaces them for both (see [Assuming an AWS IAM role](#assuming-an-aws-iam-role)). State `region` so the S3 store is placed. `warehouse` is optional and names the Glue `CatalogId`. If you omit it, Glue uses the AWS account of the credentials, which is the role's account when a role is assumed. The account id below is a placeholder.

```sql
CREATE CONNECTION GLUE_CATALOG_CREDS
  TO 'https://glue.us-east-1.amazonaws.com'
  USER ''
  IDENTIFIED BY '{
    "region":     "us-east-1",
    "access_key": "AKIA...",
    "secret_key": "..."
  }';

CREATE VIRTUAL SCHEMA MY_LAKEHOUSE
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'GLUE_CATALOG_CREDS'
  CATALOG_KIND       = 'GLUE'
  NAMESPACE          = 'sales';
```

- `NAMESPACE` names exactly one Glue database. A value such as `sales.eu` fails.
- The adapter rejects `use_sigv4` set to `false`. The Glue kind always signs with AWS SigV4.
- The adapter rejects `use_vended_credentials` set to `true`. The Glue kind has no native credential vending.
- The adapter rejects `token`, `client_id`, `client_secret`, `oauth2_server_uri`, and `scope`. One error names every supplied field.
- The adapter signs only with the CONNECTION's credentials, or the session of the role it names. It reads no credential or region from the environment, a profile file, or instance metadata.

**Required IAM actions.** The credentials, or the assumed role, need these actions:

- `glue:GetTables`
- `glue:GetTable`
- `glue:GetPartitions`
- `s3:ListBucket` on the table buckets
- `s3:GetObject` on the table objects

**Table routing.** The adapter routes each Glue table by its declared table type before it reads the storage descriptor. A skipped table appears in `SKIPPED_TABLES` with the Glue value that decided the skip (see [Reading SKIPPED_TABLES](#reading-skipped_tables)).

| Glue table | Result |
|---|---|
| `Parameters.table_type` is `ICEBERG` (any letter case) with a non-empty `metadata_location` | Read as an Iceberg table |
| `table_type` is `ICEBERG` with an absent or empty `metadata_location` | Skipped |
| Any other `table_type`, for example `delta` | Skipped, naming the value |
| No `table_type`, and `InputFormat` is `org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat` | Read as a Parquet table |
| Parquet table with `Parameters."projection.enabled"` set to `true` | Skipped: partition projection registers no partition in Glue, so a read would return zero rows |
| No `table_type`, and any other `InputFormat` (ORC, text, JSON, Avro, symlink) | Skipped, naming the input format |
| `TableType` is `VIRTUAL_VIEW` | Skipped |

**Iceberg tables.** The adapter reads the current `metadata.json` that `Parameters.metadata_location` names, through the CONNECTION's static S3 credentials. The metadata file is the schema authority. The adapter never reads the Glue columns of an Iceberg table. The same Iceberg planner plans the table as plans an Iceberg REST table, so delete handling, name mapping, and file pruning apply. `metadata_location` names the same snapshot as a REST `loadTable`. A metadata file the adapter cannot read fails the listing and names the table.

**Parquet tables.** The Glue columns, in declared order, followed by the partition keys, are the table's columns. Each column is nullable. `CREATE VIRTUAL SCHEMA`, `REFRESH`, and `SET PROPERTIES` record them in each column's `adapterNotes`, so a Glue column change takes effect at the next `REFRESH`. The adapter reads no Parquet footer at plan time. A data file column binds to the Glue column whose name it matches ignoring letter case. A partition key that a data file also stores as a column reads the partition value.

| Hive type in Glue | Exasol type |
|---|---|
| `tinyint`, `smallint`, `int` or `integer`, `bigint` | `DECIMAL(3,0)`, `DECIMAL(5,0)`, `DECIMAL(10,0)`, `DECIMAL(20,0)` |
| `float`, `double` | `DOUBLE PRECISION` |
| `boolean` | `BOOLEAN` |
| `string`, `varchar(n)`, `char(n)` | `VARCHAR(2000000)` |
| `date` | `DATE` |
| `timestamp` | The catalog-declared timestamp type: `TIMESTAMP(6)` on Exasol 2025.x and later, bare `TIMESTAMP` on 8.x |
| `decimal(p,s)`, or `decimal` for `decimal(10,0)` | `DECIMAL(p,s)`, or `VARCHAR(2000000)` when the precision or scale is outside Exasol's `DECIMAL` domain |
| `array<...>`, `map<...>`, `struct<...>` | JSON `VARCHAR(2000000)` |
| `binary` | Lowercase hex `VARCHAR(2000000)` (see [Binary columns](#binary-columns)) |
| An unrecognized type, or a malformed type string | Declared `VARCHAR(2000000)`, and refused when a query reads it |

A refused column fails only the queries that read or emit it. The refusal reason quotes the Hive type string. A table whose every column is refused is refused as a whole.

**Partition values.** The adapter takes each partition's values from `GetPartitions`, in the order of the table's partition keys. It never parses a value from the location path. The Hive literal `__HIVE_DEFAULT_PARTITION__` reads NULL. A partition whose value count differs from the partition-key count fails the query and names the partition's location. Every query reads the Glue metadata again. It issues one `GetTable`, the paginated `GetPartitions`, and one object listing per kept partition. The adapter caches nothing.

**Data files.** The adapter lists each kept partition's location by its raw object key, without percent-decoding. A value `a b/c` is stored at the literal key `p_str=a b%2Fc/`, and the listing finds it. An unpartitioned table is listed at its table location. The file rule is the any-direct-child pattern:

- A data file is a direct child of the location, with any name. Trino writes files without an extension, so a `.parquet` suffix is not required.
- An object below a subdirectory is not read.
- An object whose name starts with `_` or `.`, such as `_SUCCESS`, is not read.
- A zero-length object is not read.
- A partition outside the table location in the same bucket is read, and its files carry absolute paths. The scheme `s3a://` addresses the same store as `s3://`.

**Partition pruning.** The adapter prunes partitions on their Glue values before it lists their locations. The shared partition predicate compares each value under the partition key's declared type. String, integer, decimal, float, double, date, timestamp, and boolean keys compare in their own type, and a `LIKE` on a string key matches each value against its pattern. A key of any other type, a literal of another type than the key's, and a literal the type cannot represent exactly prune nothing. The adapter does not send the predicate to Glue in the `Expression` of `GetPartitions`. The full predicate still applies above the scan, so pruned and unpruned queries return the same rows.

**Failures.** A kept partition that the adapter cannot read faithfully fails the query. The error names the partition's values and location and states the cause. The adapter never skips such a partition, because a skipped partition returns wrong rows.

- A kept partition with an ORC input format fails with `its input format '...' is not Parquet`.
- A kept partition in a bucket other than the table's bucket fails and names both buckets.
- A pruned partition never fails the query, because it contributes no row.
- A table dropped from Glue after the virtual schema was created fails and states that it does not exist.
- A table re-registered in an unsupported format fails with the reason its listing would skip it.
- Glue errors name the operation, the service error code, and the service message. `EntityNotFoundException` names the missing database or table.
- The adapter retries throttling and server errors up to 5 attempts per call, and each call ends within 30 seconds.
- If the signing time differs from the AWS time, the error states that the clock of the Exasol node differs from AWS time.

**Scoped exceptions.** These Glue cases are deliberate limits:

- A Hive table with partition projection is skipped, because Glue registers no partition for it.
- An ORC, Delta (Athena), text, JSON, Avro, or symlink table is skipped.
- A `warehouse` that names another account's `CatalogId` is untested (#TBD). To read another account's catalog, assume a role in that account and omit `warehouse`.
- Lake Formation grants are not evaluated (see [Security](security.md#aws-glue-credentials-and-lake-formation)).

## Direct storage (raw Parquet, no catalog)

Set `CATALOG_KIND = 'DIRECT_STORAGE'` to read a plain directory tree of Parquet files with **no
catalog service at all** — no Iceberg REST, no Unity Catalog. Every first-level directory under the
CONNECTION address (joined with `NAMESPACE` when set) becomes one table; every `*.parquet` file
found anywhere below it, at any depth, is that table's data. A path segment that starts with `_` or
`.` (for example `_delta_log/`, `_SUCCESS`, `.spark-staging`) is excluded from both directory
discovery and file eligibility, so a loose file directly under the base path serves no table, and a
directory with no eligible file is skipped rather than served empty.

The file rule is the `**/*.parquet` pattern. An object whose name lacks the `.parquet` suffix is
never read. A zero-length object is never a data file, even with the suffix.

**CONNECTION shape.** The address is the storage base path itself — an `s3://`/`s3a://` bucket
prefix, or an `abfss://<container>@<account>.dfs.core.windows.net/<prefix>` container prefix — not a
catalog URI. The password carries ONLY storage credentials (the same S3 or Azure fields every other
recipe on this page uses): no catalog-auth field is accepted, and supplying one is a rejected
CONNECTION rather than a silently ignored one. `warehouse`, `token`, `client_id`, `client_secret`,
`oauth2_server_uri`, `scope`, `use_sigv4`, and `use_vended_credentials` (S3-vending; Azure vending
does not apply here) are all rejected under this kind. The address scheme must agree with the
credential shape: `s3`/`s3a` for S3 credentials, `abfss` only for Azure credentials — `abfs` (without
the trailing `s`) is rejected, naming `abfss` as the accepted spelling.

The address and every directory name below it are literal object keys. A `%`, `#`, `?`, or non-ASCII
character is part of the key, never an escape, so `s3://warehouse/events%3D` names the key
`events%3D`, and a directory `p%3D` or `données` is served as a table under that name.

```sql
CREATE CONNECTION DIRECT_STORAGE_CREDS
  TO 's3://warehouse/events'
  USER ''
  IDENTIFIED BY '{
    "endpoint":   "http://seaweedfs:8333",
    "region":     "us-east-1",
    "access_key": "lhadmin",
    "secret_key": "lhadminsecret123",
    "path_style": true
  }';

CREATE VIRTUAL SCHEMA MY_RAW_PARQUET
USING LHVS.LAKEHOUSE_ADAPTER WITH
  CATALOG_CONNECTION = 'DIRECT_STORAGE_CREDS'
  CATALOG_KIND       = 'DIRECT_STORAGE'
  ALLOW_HTTP         = 'true';
```

**Public S3 buckets.** A bucket that anyone may list and read needs no key pair. Omit
`access_key`, `secret_key`, and `session_token`, or leave them empty, and the adapter and the scan
send unsigned requests. `region` must still name the bucket's region.

```sql
CREATE CONNECTION PUBLIC_SAMPLES
  TO 's3://example-public-bucket/lake'
  USER ''
  IDENTIFIED BY '{ "region": "eu-central-1" }';
```

**The three properties.**

| Property | Default | Meaning |
|---|---|---|
| `NAMESPACE` | absent (the CONNECTION address alone is the base path) | Narrows discovery to a subtree: joined onto the CONNECTION address with a single `/` to form the storage base path. Not a `catalog.schema` reference — there is no catalog to resolve it against |
| `MERGE_SCHEMA` | `TRUE` | `TRUE` reads every listed file's footer and folds them into one declared schema (widening a narrower numeric/date type into a wider one, unioning columns present in only some files). `FALSE` samples only the lexicographically first file's footer and declares that schema alone — cheaper, but a column or a wider type that only a later file carries is invisible, and a file whose column type is wider than the sampled type fails every query that reads the column, even when its values fit (a narrower one is read widened). `FALSE` takes the partition keys from the sampled file's path alone too, so it requires every file to share one partition layout: a key only other files carry is ignored, and a file lacking a sampled key reads NULL for it |
| `HIVE_PARTITIONING` | `TRUE` | `TRUE` declares each `key=value` directory segment below a table's root as a `VARCHAR` partition column and prunes files on it when a query is planned (see *Partition columns* below). `FALSE` reads such segments as plain directories: no partition column and no pruning |

An unparseable `MERGE_SCHEMA` or `HIVE_PARTITIONING` value is rejected rather than defaulted, since a
typo that silently selected the opposite mode would return a narrower schema instead of an error.

**What takes effect at `REFRESH`.** `CREATE VIRTUAL SCHEMA`, `REFRESH`, and `SET PROPERTIES` read the
footers and record each column's declared source shape in its `adapterNotes`. A query then plans from
those notes and reads no footer. So a `MERGE_SCHEMA` or `HIVE_PARTITIONING` change, a file that
changes a column's type, and a file that adds a column or a partition key all take effect at the next
`REFRESH` or `SET PROPERTIES`. Until then a source column added later stays undeclared, and a file
column wider than the declared type fails the query that reads it, naming the column and both types.
A virtual schema created before this release has no column notes: every query on it fails, naming
the table, the column, and `ALTER VIRTUAL SCHEMA ... REFRESH`, which rebuilds them. There is no
migration.

**Partition columns.** Under the default `HIVE_PARTITIONING = 'TRUE'`, a directory segment below a
table's root of the form `key=value`, at any depth and in any order (never the file name itself),
declares the partition column `KEY` as `VARCHAR(2000000)`: a directory value carries no type, and a
type inferred from the values seen would change whenever a new directory appeared. Partition columns
follow the Parquet columns, in the order each key first appears in the listing. The value is
percent-decoded (`region=a%2Fb` reads `a/b`), and `__HIVE_DEFAULT_PARTITION__` or an empty value
reads NULL. Under `MERGE_SCHEMA = 'TRUE'` a table's partition columns are the union of every file's
keys, and a file whose path lacks one of them reads NULL for it. Keys compare by their uppercase
form, the name they are declared under, which gives three rules:

- Two keys that differ only in case (`Year=` and `year=`) fail `CREATE VIRTUAL SCHEMA` and `REFRESH`,
  naming both spellings and a path carrying each, since neither directory encoding is preferred over
  the other. The check covers every listed file under both merge modes, because it reads no footer.
  A query over a table whose files carry both spellings of a declared key fails the same way, so a
  `YEAR=2027/` file added under a table declared from `year=` directories fails its queries until
  the directories are renamed. A key matches its declared column by this uppercase form, and the
  value stays as the directory wrote it, so a table declared from `year=` directories keeps reading
  after its files move under `YEAR=` directories.
- A key that names a Parquet column (a `k=` segment over a file storing `K`) overrides it: `K` is
  declared once, as the `VARCHAR` partition column, and every row reads the directory value, never
  the file's stored one.
- A table where some but not all of the files storing such a column carry the key's segment fails
  the statement, naming the column, the key, and a file lacking the segment (a
  `k=__HIVE_DEFAULT_PARTITION__/` or empty `k=/` segment counts as present, and reads NULL). Under
  `MERGE_SCHEMA = 'TRUE'` any such file fails it; under `'FALSE'` only the sampled file itself is
  checked, and an unsampled file with the same problem stays undetected.

Before this release a `key=value` directory was read as a plain directory; set
`HIVE_PARTITIONING = 'FALSE'` to keep that behavior across the upgrade.

**Parquet types.** The adapter reads each column's Parquet physical type and annotation, and declares the Exasol type below. Where Exasol has no matching type, the adapter declares the column `VARCHAR(2000000)`. The adapter refuses the columns in the last row.

| Parquet type | Exasol type |
|---|---|
| `BOOLEAN` | `BOOLEAN` |
| `INT32` annotated `INT(8)` or `INT(16)`, signed or unsigned | `DECIMAL(3,0)` or `DECIMAL(5,0)` |
| `INT32` unannotated, or annotated `INT(32, true)` | `DECIMAL(10,0)` |
| `INT32` annotated `INT(32, false)`, and `INT64` signed or unsigned | `DECIMAL(20,0)` |
| `FLOAT`, `DOUBLE` | `DOUBLE PRECISION` |
| `BYTE_ARRAY` annotated `STRING`, and a top-level `ENUM` | `VARCHAR(2000000)` |
| Unannotated `BYTE_ARRAY` and `FIXED_LEN_BYTE_ARRAY`, `UUID`, `BSON` | Lowercase hex `VARCHAR` (see [Binary columns](#binary-columns)) |
| `INT32` annotated `DATE` | `DATE` |
| `DECIMAL(p,s)` | `DECIMAL(p,s)` when p is at most 36, else `VARCHAR(2000000)` holding the decimal text |
| `INT64` annotated `TIMESTAMP` in `MILLIS`, `MICROS`, or `NANOS`, and `INT96` | `TIMESTAMP`, which Exasol stores as `TIMESTAMP(3)`. Digits below the millisecond are dropped ([#461](https://github.com/exasol-labs/lakehouse-engine-rs/issues/461)) |
| `TIME`, `INTERVAL` | `VARCHAR(2000000)` holding text |
| `LIST`, `MAP`, and a group (struct) | `VARCHAR(2000000)` holding JSON |
| `GEOMETRY`, `GEOGRAPHY` | `VARCHAR(2000000)`, refused when a query reads the column |

A null value reads as SQL NULL in every type.

**Iceberg or Delta directory caveat.** Pointing this catalog kind at a directory that is actually an
Iceberg table or a Delta table is a supported but almost always wrong choice: direct storage knows
nothing about snapshots, manifests, or the transaction log, so it reads every physical Parquet file
under the directory, including files a real Iceberg snapshot or Delta log would mark deleted,
tombstoned, or superseded — the `_delta_log/` directory itself is silently skipped by the `_`-prefix
exclusion rule above, not read. This returns wrong rows, not an error. If you actually want a
catalog-aware, delete-correct read of an Iceberg or Delta table, use the matching kind instead: leave
`CATALOG_KIND` absent (Iceberg REST, the default) or set it to `'UNITY_CATALOG'` — see the recipes
above.

**Footer cost.** Every `CREATE VIRTUAL SCHEMA` and every `REFRESH` lists the directory tree
and reads Parquet file footers directly from object storage — there is no manifest, snapshot, or log
to consult instead, unlike the Iceberg REST and Unity Catalog kinds. `MERGE_SCHEMA = 'FALSE'` bounds
this to one footer read per table; the default `'TRUE'` reads every file's footer. Planning a query
lists the table again but reads no footer, so its cost does not grow with the kept files' footers;
the scan itself is the first to read one. Partition pruning runs on the listing alone: a filter
comparing a partition column with a string literal by equality (`=`, `<>`), `IN`, a NULL check
(`IS NULL`, `IS NOT NULL`), or a range (`<`, `<=`, `>`, `>=`, `BETWEEN`), combined by `AND`, `OR`,
and `NOT`, drops every file whose partition values cannot satisfy it. Range and `BETWEEN` compare
partition values as strings, the order Exasol applies to `VARCHAR`, so `month=10` sorts before
`month=9`. A filter on any other column, or one that applies a function to a partition column,
prunes no file: there is no footer-statistics pruning, because planning reads no footer, and
nothing bounds how many files a table may hold (#419).

**What a REFRESH changes.** Exasol keeps the declaration that the last successful `CREATE VIRTUAL SCHEMA` or `REFRESH` produced, so a change in storage takes effect in two steps. A new file under an existing table is read on the next query. A new table, a new column, a new partition key, or a wider column type needs a `REFRESH`. The table below assumes the default `MERGE_SCHEMA = 'TRUE'` and `HIVE_PARTITIONING = 'TRUE'`.

| Change in storage | Before the next `REFRESH` | After `REFRESH` |
|---|---|---|
| A new first-level directory holding a data file | The table does not exist. A query fails with `object ... not found` | The table is listed and returns its rows |
| A new file with the declared columns under a table | The query returns the rows of the old and new files | Same rows. The columns do not change |
| A new file with an extra column `NEW_COL` | `NEW_COL` does not exist, so a query naming it fails. A query on the declared columns returns the rows of every file | `NEW_COL` is declared after the declared columns. It reads NULL for the old files |
| A new file that stores a column as a wider integer than the declaration, for example `INT64` over `DECIMAL(10,0)` | A query that reads the column fails. The error names the column, the stored and declared types, and the table's location. No query returns a truncated value. A query on the other columns returns the rows of every file | The column is declared at the wider integer's Exasol type, `DECIMAL(20,0)` for `INT64`, and every value reads back |
| A new file under a `key=value` directory that no earlier file of the table has | The partition key does not exist, so a query naming it fails. A query on the declared columns returns the rows of every file | The key is declared as a `VARCHAR(2000000)` column after the Parquet columns. It reads NULL for files without the segment |
| A new file that stores a column at a type no widening rule folds with the type of another file, for example `INT64` and `STRING` | A query that reads the column fails. The error names the column, the stored and declared types, and the table's location. A query on the other columns returns the rows of every file | The `REFRESH` fails. The error names the column, both types, and both files. The previous declaration stays, and every other table stays queryable. A query that reads the column still fails until you fix the files |
| A table directory loses its last data file | The table returns zero rows, without an error | The table disappears. If the directory still holds an object such as `_SUCCESS`, `SKIPPED_TABLES` lists it with the reason `holds no data file` (see [Reading SKIPPED_TABLES](#reading-skipped_tables)) |

**Limitation: mixed timestamp units do not fold.** The type-widening rules this kind applies when
folding schemas cover integer, float, and date widening, but carry no timestamp-to-timestamp rule.
Two files that declare the same column as `TIMESTAMP` at different units (for example microsecond in
one file, nanosecond in another) fail to fold under the default `MERGE_SCHEMA = 'TRUE'`. Set
`MERGE_SCHEMA = 'FALSE'` to work around it — the sampled file's declared unit then wins, and a file
is read only when its unit equals the sampled unit or is coarser. A file at a finer unit fails every
query that reads the column.

## Binary columns

Exasol has no binary type, so every source reads a binary column as lowercase hex text, the text format of Exasol's `HASHTYPE`.

| Source type | Exasol type |
|---|---|
| Iceberg `fixed(L)`, Parquet `FIXED_LEN_BYTE_ARRAY(L)` | `VARCHAR(2L)` |
| Iceberg `uuid`, Parquet `UUID` | `VARCHAR(32)` |
| Iceberg, Delta, Unity Catalog, and Glue `binary`, Parquet unannotated `BYTE_ARRAY` and `BSON` | `VARCHAR(2000000)` |

- An empty value reads as NULL, as an empty `VARCHAR` does in Exasol.
- A `uuid` reads as 32 hex digits, such as `f79c3e09677c4bbda4793f349cb785e7`, not as the hyphenated form that Spark and Trino display. `CAST(col AS HASHTYPE)` accepts it.
- A value longer than 1,000,000 bytes fails the query. The error names the column and the value's size.
- A binary member of a nested column, or a binary map key, renders as a hex JSON string.
- A binary partition column reads its partition value as the same hex.
- A filter, `ORDER BY`, `MIN`, or `MAX` on the column returns what native Exasol returns over the same hex text. Lowercase hex sorts in byte order.
- A comparison with a lowercase hex literal of even length, such as `WHERE payload = '00abff'`, compares the raw bytes, so partition values, Iceberg partition transforms such as `bucket`, and file statistics still prune, also in a join. Any other literal compares the hex text, and `'00ABFF'` matches nothing.
- A filter on an Iceberg `uuid` column skips no manifest or data file at plan time, by partition values, partition transforms, or column bounds. Iceberg writers disagree on the order of `uuid` bounds ([apache/iceberg#14216](https://github.com/apache/iceberg/issues/14216)), so pruning on them could drop matching rows. The scan still compares the raw bytes, so Parquet row-group statistics prune.

`BINARY_AS_STRING = 'TRUE'` reads every top-level variable-length binary column of the virtual schema as UTF-8 text, like Spark's `spark.sql.parquet.binaryAsString`. Use it for files that a legacy writer such as Impala or Hive stored as unannotated `BYTE_ARRAY` strings. A value that is not valid UTF-8 fails the query with an error that names the column. Fixed-length binary, `uuid`, and binary members of nested columns stay hex. Filters on a text column compare the text, so they no longer prune by file statistics. The property applies from the next query after `ALTER VIRTUAL SCHEMA ... SET`, without a `REFRESH`.

A catalog-declared source reads a column by its declared type. A Glue column declared `string` over a data file that stores a `BYTE_ARRAY` without the string annotation reads as text. Direct storage reads a top-level Parquet `ENUM` column as text. A nested `ENUM` member is refused (#TBD).

`GEOMETRY` and `GEOGRAPHY` columns are refused on every source. A query that reads a refused column fails at plan time and names the column and its type. A query on the other columns succeeds.

## Choosing which tables to expose

`TABLE_INCLUDE` and `TABLE_EXCLUDE` choose which source tables a virtual schema exposes. Both are optional, and a schema that sets neither exposes every table. Each holds a comma-separated list of patterns, for example `TABLE_EXCLUDE = 'AUDIT_LOG, TMP_*'`.

A table is exposed when `TABLE_INCLUDE` is absent or one of its patterns matches the table, and no `TABLE_EXCLUDE` pattern matches it. A table that matches both lists stays hidden. With `TABLE_INCLUDE = 'ORDERS*'` and `TABLE_EXCLUDE = 'ORDERS_TMP'`, the schema exposes `ORDERS` and `ORDERS_2024` and hides `ORDERS_TMP`.

**Pattern syntax:**

- `*` matches any run of characters, including none. `?` matches exactly one character.
- Every other character matches only itself. `[`, `]`, and `\` are not special.
- A pattern matches the whole name, so `ORDERS` does not match `ORDERS_2024`.
- The adapter removes the whitespace around each entry and uppercases it, so ` orders_?0* ` matches `ORDERS_2024`.
- An empty entry, such as the one in `'ORDERS,,AUDIT_LOG'`, fails the statement with `expected a comma-separated list of non-empty table name patterns`.

**What a pattern matches:** the Exasol virtual table name, not the catalog identifier. The name is the namespace segments below `NAMESPACE` plus the table name, joined with `__` and uppercased. The table `orders` in the child namespace `staging` is `STAGING__ORDERS`, so `TABLE_EXCLUDE = 'STAGING__*'` hides every table of that child namespace.

**When the filter applies:**

- `CREATE VIRTUAL SCHEMA` and a plain `REFRESH` declare only the exposed tables.
- `ALTER VIRTUAL SCHEMA ... SET TABLE_INCLUDE = ...` or `SET TABLE_EXCLUDE = ...` re-lists the source. Exasol drops the virtual tables the new filter hides and creates the ones it exposes. `SET ... = null` removes the property.
- `REFRESH TABLES` treats a hidden table as a table the source does not serve, so it cannot add a hidden table back.
- The adapter never loads a hidden table. A hidden table that cannot be read, or that the listing would skip, therefore never fails the statement.
- `SKIPPED_TABLES` holds no entry for a hidden table. See [Reading SKIPPED_TABLES](#reading-skipped_tables).

## Refreshing named tables

`ALTER VIRTUAL SCHEMA <name> REFRESH TABLES <table> [<table> ...]` re-declares only the named tables, and every other virtual table keeps its declaration. Separate the names with spaces. The adapter lists only the source's table names, then loads the metadata of the named tables alone. A table that fails to load, or a name collision among tables, therefore fails the statement only when the statement names that table or that name. A named table resolves exactly as a plain `REFRESH` resolves it, including every catalog identifier that folds to the name.

- A named table the source lists and loads is re-declared, or created when it has no virtual table yet.
- A named table the source no longer lists, or now skips, loses its virtual table.
- A name that matches no table changes nothing and does not fail the statement.

A `REFRESH TABLES` after an upgrade writes the identifier note of the named tables only. Run one plain `ALTER VIRTUAL SCHEMA <name> REFRESH` after the upgrade, so every table gets its note. A plain `REFRESH` also picks up every new table of the source.

## Unsupported and unreadable tables

`CREATE VIRTUAL SCHEMA`, `REFRESH`, and `SET PROPERTIES` follow one rule under every catalog kind:

- **An unsupported table is skipped.** The adapter cannot read a table of this kind, for example a view, an ORC table, or a Lakekeeper Delta generic table with an unknown reader feature. The virtual schema leaves it out and records the reason in [SKIPPED_TABLES](#reading-skipped_tables). A location without a data file is skipped too.
- **A table that cannot be read fails the statement.** The table is of a supported kind, but its load fails: the catalog or the storage refuses the read (HTTP 403), a file is missing or corrupt, two files store a column at types that do not fold, or the catalog or the storage is down. The error names the first such table and the cause.
- **A listing finds only the problems of what it reads.** For a Unity Catalog table and a Glue Parquet table it reads the catalog entry alone. A missing, corrupt, or refused file, and an unsupported reader feature of a Unity Catalog Delta table, therefore fail the query that reads the table.

```text
table 'SALES__ORDERS' cannot be read: failed to load table 'prod.sales.orders': catalog request failed with HTTP 403: ...
If only this table is affected, exclude it with the TABLE_EXCLUDE property.
```

To use the other tables before the cause is fixed, hide the table. `SET` replaces the previous value, so repeat the patterns that `TABLE_EXCLUDE` already holds:

```sql
ALTER VIRTUAL SCHEMA MY_LAKEHOUSE SET TABLE_EXCLUDE = 'SALES__ORDERS';
```

A hidden table stays hidden after the cause is fixed, until you remove it from `TABLE_EXCLUDE`. A failed `REFRESH` changes nothing: every declared table keeps its declaration.

## Reading SKIPPED_TABLES

When a table is missing from a virtual schema, `SKIPPED_TABLES` says why. Every catalog kind records there the unsupported tables its listing skips. List them with:

```sql
SELECT SCHEMA_NAME,
       JSON_EXTRACT(ADAPTER_NOTES, '$.SKIPPED_TABLES#.table', '$.SKIPPED_TABLES#.reason')
       EMITS (SKIPPED_TABLE VARCHAR(2000), REASON VARCHAR(2000000))
FROM SYS.EXA_ALL_VIRTUAL_SCHEMAS
WHERE ADAPTER_NOTES LIKE '%"reason"%';
```

The query returns no row for a virtual schema that skips nothing. The adapter also writes one warning line per skip.

`ADAPTER_NOTES` holds a JSON object. Its `SKIPPED_TABLES` value is an array with one object per skipped entry, in listing order. `table` is the catalog identifier. `reason` states why the entry was skipped.

| Catalog kind | `reason` |
|---|---|
| Iceberg REST | `catalog reported it is not a loadable Iceberg table` when `loadTable` answers 404, the load error when it answers 400 |
| Unity Catalog and Glue | The catalog value that decided the skip, for example `table_type=VIEW` or `InputFormat=org.apache.hadoop.hive.ql.io.orc.OrcInputFormat` |
| Direct storage | `holds no data file` |
| Lakekeeper generic tables | `generic table reports no format`, `unsupported Delta table: ...`, `holds no data file`, or that a generic table of format `iceberg` must be registered as an Iceberg table |

A listing that skips nothing records an empty array, and a plain refresh replaces the previous array. A namespace whose every entry is skipped still creates an empty virtual schema.

A `REFRESH TABLES` merges `SKIPPED_TABLES` with the persisted array instead of replacing it. A named table contributes the skip its fresh load gives it, or none when it loads. An unnamed table keeps its persisted entry only while the source still lists it. An entry whose table the source no longer lists is dropped. An unnamed table is not loaded, so its entry can be stale until the next plain `REFRESH`.

Exasol rejects an `ADAPTER_NOTES` value longer than 2,000,000 bytes. The adapter therefore keeps the longest prefix of `SKIPPED_TABLES`, in listing order, that fits. It records the number of dropped entries in `SKIPPED_TABLES_OMITTED`, a string. The entry exists only when the count is above zero, and a plain refresh removes it once every skip fits. The warning lines still name every skip. A `REFRESH TABLES` adds the persisted count to the entries its own cap drops, so after it `SKIPPED_TABLES_OMITTED` is an upper bound until the next plain `REFRESH`.

## Reading a table's catalog identifier

Each virtual table records its catalog identifier in its own adapter notes, in the `name` member of a JSON object. Read it with:

```sql
SELECT TABLE_NAME, ADAPTER_NOTES FROM SYS.EXA_ALL_VIRTUAL_TABLES WHERE TABLE_SCHEMA = 'MY_LAKEHOUSE';
```

Iceberg REST, Unity Catalog, and Glue record the dot-joined namespace and table name, for example `{"name":"sales.orders"}`. Direct storage records the original-cased directory name alone. A pushdown reads the identifier from this note, so a table without one fails with an error that names the table and `ALTER VIRTUAL SCHEMA ... REFRESH`.

## Table and column comments

The adapter passes each source table's and column's description to Exasol as its comment. Read
them with:

```sql
SELECT TABLE_NAME, TABLE_COMMENT FROM SYS.EXA_ALL_TABLES WHERE TABLE_SCHEMA = 'MY_LAKEHOUSE';
SELECT COLUMN_TABLE, COLUMN_NAME, COLUMN_COMMENT FROM SYS.EXA_ALL_COLUMNS
WHERE COLUMN_SCHEMA = 'MY_LAKEHOUSE';
```

| Catalog kind | Table comment | Column comment |
|---|---|---|
| Iceberg (REST or Glue) | the `comment` table property | the top-level field's `doc` |
| Unity Catalog (Delta and Parquet) | the table's `comment` | the column's `comment` |
| Glue Hive Parquet | the table's `Description` | the column's or partition key's `Comment` |
| Direct storage | none | none |

- A nested column shows its own top-level description, not those of its members.
- A NUL character in a description is removed, because Exasol drops the text after it.
- Table comments need Exasol 2025.1 or later. Exasol 8 shows column comments only.
- A description longer than 2000 characters, Exasol's limit, is cut to its first 2000 characters.
- Comments change at `CREATE`, `REFRESH`, and `SET PROPERTIES`. `REFRESH TABLES` changes only the
  comments of the tables it names. `COMMENT ON` a virtual table or column is rejected.
- Comments are listing metadata, visible to every user who can see the virtual schema.
  A CONNECTION that sets `permission_check` does not hide the comments of a table the user may not
  read.

## Catalog request timeouts and retries

Every request to an Iceberg REST catalog, a Lakekeeper management API, an OPA server, a Unity Catalog, or an OAuth2 token endpoint stops waiting on a catalog that stays silent for 10 seconds. A catalog that hangs therefore fails `CREATE VIRTUAL SCHEMA`, `REFRESH`, `SET PROPERTIES`, or a query within 30 seconds, retries included. It no longer blocks the statement. An answer that keeps arriving is read to its end, however long the transfer takes. The Glue Iceberg REST endpoint is an Iceberg REST catalog and gets the same limits. No virtual schema property changes them.

| Limit | Value |
|---|---|
| One connection attempt | 10 seconds |
| Read timeout: the wait for the answer's headers, counted from the attempt's start, and then for each next part of the body | 10 seconds |
| Attempts per request | 5, the first one included |
| Retry window: no retry starts that could wait for its answer past it | 30 seconds after the first attempt started |
| Wait before retry 1, 2, 3, and 4 | Up to 250 ms, 500 ms, 1 s, and 2 s, at least half of that and chosen at random, or the time a `Retry-After` header states |

The adapter retries these failures:

- an attempt that reaches its connect timeout or read timeout before the answer's headers arrive
- a connection that the catalog refuses, resets, or aborts
- an HTTP/1.1 or HTTP/2 connection that the catalog closes before its answer begins, with or without a TLS `close_notify`, as a proxy does when it reloads or ends an idle keep-alive connection
- an answer with HTTP 408, 429, 502, 503, or 504

A retry sends the same request again, with the same headers and body. A SigV4 signature and an OAuth2 token outlive the 30 seconds, so a retry is not signed again.

These failures are not retried. They fail the request at the first attempt:

- a DNS failure, such as a host name that does not resolve
- a TLS failure, such as an `https://` URL to a server that answers in plain HTTP
- an answer with any other HTTP status, such as 404 or 500

`Retry-After` is read as a number of seconds or as an HTTP date in the IMF-fixdate form, such as `Sun, 06 Nov 1994 08:49:37 GMT`. The RFC 850 and asctime date forms are ignored, so the backoff wait applies. A wait counts against the 30 seconds. A retry needs at least 10 seconds of them left after its wait, the read timeout of its attempt. Otherwise the wait is not taken, and the request fails at once with the answer or error it holds.

When the retries end, the error is that of the last attempt, such as its HTTP status and answer, or `operation timed out` for an attempt that reached a timeout. An error quotes at most the first 4096 bytes of an answer, so a proxy's HTML error page does not fill it.

An answer body whose next part does not arrive within 10 seconds fails the request at once, without a retry. The error names the answer's HTTP status and `operation timed out`.

Every `loadTable` asks only for the snapshots that branches and tags reference (`snapshots=refs`), so a long snapshot history does not enlarge the answer.

The AWS Glue Data Catalog kind and direct storage do not send their requests through this client. The Glue Data Catalog client applies its own limits through the AWS SDK, see [AWS Glue Data Catalog](#aws-glue-data-catalog-catalog_kind--glue).

## Storage request timeouts and retries

No request to S3-compatible storage or ADLS Gen2 has a limit on its whole duration, and a download is cancelled only when it stalls. This covers listings, the reads of table files, Iceberg metadata and manifest files, Delta log files, and delete files, and the export's writes. A download that keeps receiving data over a slow link, such as a busy forward proxy, completes however long it takes. No virtual schema property changes these limits.

| Limit | Value |
|---|---|
| Whole request | No limit |
| Read timeout: the wait for the answer's headers, and then for each next part of the body | 10 seconds |
| Export write: the wait from the start of sending the body, up to 5 MiB, until the answer's headers | 2 minutes |
| Retries per request | 10 |
| Retry window: no retry starts after it | 10 minutes after the first attempt started |

A request that reaches one of these timeouts, that the storage refuses or resets, or that is answered with HTTP 408, 429, or 5xx is retried. A retried download resumes at its first byte not yet received. A retry sends the request as first signed, and S3 and Azure accept a signature for 15 minutes, so the 10-minute window never outlasts it.

A storage endpoint that accepts connections and never answers fails the statement within 3 minutes: 11 attempts of 10 seconds and the waits between them. The error states `operation timed out`.

## Addressing

The adapter UDF runs **inside** the Exasol container. Every address in the CONNECTION must resolve from there, through the node's system resolver, which reads `/etc/hosts`, `/etc/resolv.conf`, and any other name service `/etc/nsswitch.conf` names. Each UDF VM keeps a resolved address for 30 seconds. It keeps no failed lookup, so a retry looks the name up again. Use internal hostnames, for example `iceberg-rest`, `seaweedfs`, `lakekeeper`, `keycloak`, or `unitycatalog`. Never use `localhost` or the Docker host gateway. A Databricks-managed Unity Catalog is a public HTTPS endpoint, so it needs no internal hostname — just network egress from the Exasol node. A network that allows egress only through a forward proxy needs the [proxy settings](install.md#proxy).
