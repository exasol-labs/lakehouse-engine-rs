[lakehouse-engine](../README.md) › [Docs](index.md) › File tables

---

# File tables

A virtual schema with `CATALOG_KIND = 'LAKEKEEPER'` lists every Lakekeeper generic table whose format is not `iceberg`, `delta`, or `parquet`, such as `pdf` or `png`, as a *file table*. A file table has one row per file under the table's base location. Its `FILE_URL` column is a presigned URL that reads the file, so a scalar UDF in any Exasol script language can fetch the file and process it, for example with OCR.

## Columns

Every file table has the same five columns. The adapter declares them without reading any file.

| Column | Type | Value |
|--------|------|-------|
| `FILE_PATH` | `VARCHAR(2000000) UTF8` | The object key relative to the base location, as stored, with no percent-encoding: `scans/my scan#1.pdf` |
| `FILE_SIZE` | `DECIMAL(18,0)` | The object's size in bytes |
| `LAST_MODIFIED` | `TIMESTAMP` (microseconds where the Exasol version supports them) | When the object was last written, in UTC |
| `CONTENT_TYPE` | `VARCHAR(2000000) UTF8` | The media type of the file extension, without regard to case: `application/pdf`, `image/png`, `text/plain`. An unknown extension or none gives `application/octet-stream` |
| `FILE_URL` | `VARCHAR(2000000) UTF8` | A URL that reads the file with an HTTP `GET` |

`FILE_SIZE` and `LAST_MODIFIED` are never NULL. The character columns are reported nullable, as every Exasol character column is, because Exasol reads an empty string as NULL.

The listing covers every object at any depth under the base location. It leaves out an object whose name or directory starts with `_` or `.`, such as `_tmp/d.pdf` or `.keep`, and every zero-length object, an empty file or a directory marker alike.

## Register a file table

Register a generic table with Lakekeeper's management API, then upload the files under the base location Lakekeeper assigns. Lakekeeper accepts a format of lowercase letters, digits, `_`, and `-`.

```bash
curl -X POST "$LAKEKEEPER/lakekeeper/v1/$WAREHOUSE_ID/namespaces/docs/generic-tables" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name": "scans", "format": "pdf", "doc": "Scanned invoices"}'
```

The virtual schema needs the [Lakekeeper generic tables](catalogs.md#lakekeeper-generic-tables-catalog_kind--lakekeeper) setup: `CATALOG_KIND = 'LAKEKEEPER'`, a storage credential in the CONNECTION (vended, static keys, or an assumed role; on ADLS `account_key` or vending), and a `select` grant for the CONNECTION's identity. A `REFRESH` picks up a newly registered table. Files added later need no refresh: every query lists the base location again.

## Query a file table

```sql
SELECT FILE_PATH, FILE_SIZE, CONTENT_TYPE
FROM my_lakehouse.scans
WHERE CONTENT_TYPE = 'application/pdf' AND FILE_SIZE < 10000000;
```

A filter on `FILE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, or `CONTENT_TYPE` drops files before the scan, as a partition filter does. The scan then signs no URL for a dropped file. A filter on `FILE_URL` drops no file in advance.

A file table takes part in filters, aggregates, `ORDER BY ... LIMIT`, and joins as any table does. It is never one of the pair of a [broadcast join](query-guide.md#joins).

## Process the files with a UDF

Pass `FILE_URL` to a scalar UDF that fetches it. The Exasol nodes need network access to the storage endpoint, which the scan already uses.

```sql
CREATE OR REPLACE PYTHON3 SCALAR SCRIPT udfs.fetch_size(url VARCHAR(2000000))
RETURNS DECIMAL(18,0) AS
import urllib.request
def run(ctx):
    with urllib.request.urlopen(ctx.url, timeout=60) as response:
        return len(response.read())
/

SELECT FILE_PATH, udfs.fetch_size(FILE_URL) FROM my_lakehouse.scans;
```

### A Rust UDF

A Rust UDF runs in the same Rust script language container (SLC) as the engine. Build it as a `cdylib` against the `exasol-udf-sdk` and `exasol-udf-macros` versions the engine uses, with the same Rust toolchain, in the same builder image, or the SLC refuses to load it ([Install](install.md)).

`Cargo.toml`:

```toml
[package]
name = "fetch-file"
version = "0.1.0"
edition = "2024"

[lib]
crate-type = ["cdylib"]

[dependencies]
exasol-udf-sdk = "0.34.0"
exasol-udf-macros = "0.34.0"
reqwest = { version = "0.13", default-features = false, features = ["blocking", "rustls"] }
sha2 = "0.10"
```

`src/lib.rs`:

```rust
use exasol_udf_macros::exasol_udf;
use exasol_udf_sdk::context::UdfContext;
use exasol_udf_sdk::error::UdfError;
use sha2::{Digest, Sha256};

/// The SHA-256 of the file behind a FILE_URL, in lowercase hex.
#[exasol_udf(name = "FILE_SHA256", input(url: String))]
fn file_sha256(ctx: &mut dyn UdfContext) -> Result<Option<String>, UdfError> {
    let Some(url) = ctx.get_string(0)? else {
        return Ok(None);
    };
    // Report the status only: the URL is a credential.
    let response = reqwest::blocking::get(url)
        .map_err(|e| UdfError::User(format!("fetching the file failed: {}", e.without_url())))?;
    let status = response.status();
    if !status.is_success() {
        return Err(UdfError::User(format!("fetching the file returned {status}")));
    }
    let bytes = response
        .bytes()
        .map_err(|e| UdfError::User(format!("reading the file failed: {}", e.without_url())))?;
    Ok(Some(format!("{:x}", Sha256::digest(&bytes))))
}
```

Build it with the engine's builder image, upload `target/release/libfetch_file.so` to BucketFS, and create the script:

```bash
docker run --rm -v "$PWD:/src" -w /src rust:1.98.1-trixie cargo build --release
```

```sql
CREATE OR REPLACE RUST SCALAR SCRIPT udfs.FILE_SHA256(url VARCHAR(2000000))
RETURNS VARCHAR(64) AS
%udf_object buckets/bfsdefault/default/udf/libfetch_file.so
/

SELECT FILE_PATH, udfs.FILE_SHA256(FILE_URL) FROM my_lakehouse.scans;
```

## How long a URL lives

- **S3-compatible storage.** `FILE_URL` is a SigV4 presigned `GET` URL for the one object, signed for one hour with the table's storage credential. Signed with a vended or assumed-role session, the storage refuses it earlier, with HTTP 403, once that session expires. Run the query again for fresh URLs.
- **ADLS Gen2 with `account_key`.** `FILE_URL` is a read-only SAS URL for the one blob, signed for one hour.
- **ADLS Gen2 with vending.** `FILE_URL` is the object's blob URL followed by the SAS Lakekeeper vends for the table, and it expires with that SAS.

## Security

`FILE_URL` is a bearer credential: whoever holds it can read the file until it expires, also outside Exasol. Treat query results that hold it like the files themselves. See [File-table URLs](security.md#file-table-urls).

- An S3 URL carries the access key ID, and a session's token, in plaintext, but never the secret key.
- An ADLS URL signed with `account_key` reads its one blob only. A CONNECTION `sas_token` may reach beyond the table, so a file table read with it is skipped with `a file table on ADLS needs an account key or vended credentials in the CONNECTION: ...`.
- Under vending, an ADLS URL carries the vended SAS, which reads and lists every file of the table. The adapter admits such a file table only when that SAS permits nothing beyond read (`r`) and list (`l`), so the URL grants no more than a `SELECT` on the table. Read ADLS file tables with a Lakekeeper principal that holds only read grants. Under a principal with write grants, the table is skipped with the reason `the vended SAS permits more than read and list (...); a file table on ADLS needs a read-only Lakekeeper principal`, and a query on a table listed earlier fails with the same reason.
- The [Lakekeeper](security.md#lakekeeper-permission-check) and [OPA](security.md#opa-permission-check) permission checks decide a file table as any generic table, before the scan signs a URL. An OPA row filter on a file column drops files as a user's filter does, so the scan signs no URL for a file the policy hides. The vended ADLS SAS reads every file of the table, so a query on an ADLS file table read under vending that an OPA row filter applies to fails with `pushdown: table '<name>' has an OPA row filter, which the adapter cannot apply: ...`.
