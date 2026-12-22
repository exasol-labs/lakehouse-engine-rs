# Feature: Vended Storage Resolution

When the CONNECTION sets `use_vended_credentials` to true, the adapter resolves the effective scan storage from a `loadTable` response. The feature covers the `X-Iceberg-Access-Delegation` header, store-address resolution, backend selection from the table location's URI scheme, host-based selection of a vended Azure SAS, the error when the catalog vends no usable credential, and joins whose sides resolve to different backends.

## Background

* The adapter loads a table with one self-issued `loadTable` GET, as often as `file-planning/pushdown-statement-state` states. The raw `LoadTableResult` feeds both Iceberg file planning and vended-credential extraction, because `RestCatalog::load_table` drops the response `config` and `storage_credentials`.
* One credential-source selection serves both backends: the longest `storage_credentials` entry whose `prefix` prefixes the table location, else the flat `config` map. The Iceberg REST spec says clients choose the longest prefix. A matched entry is authoritative for the whole credential set, so a key it omits does not fall back to `config`. The prefix comparison lowercases the URI scheme on both sides and compares everything after `://` byte-exactly.
* The backend comes from the table location's URI scheme alone: `s3://` and `s3a://` select S3, `abfss://` and `abfs://` select ADLS, and any other or missing scheme is an error naming the scheme. The Iceberg table spec makes `location` an absolute path, so a location without a scheme is a malformed catalog response.
* Under vending, credentials (the S3 key pair and session token, or the ADLS SAS) come from the selected credential source alone and are never backfilled from the CONNECTION. Addressing (`endpoint`, `region`) comes from the CONNECTION when it states a non-empty value, else from the selected source, resolved per field. When neither states one, the field is empty. An S3 store left with neither an `endpoint` nor a `region` is placed in the region S3 reports for its bucket.
* `path_style` resolves in three ordered steps: the CONNECTION's stated value, else the source's `s3.path-style-access`, else whether an `endpoint` was resolved. The last step stays because `register_side_store` gates `endpoint` on `path_style`. Both catalog kinds share this precedence through `s3_backend`.
* The vended ADLS SAS key is host-suffixed on the wire (`adls.sas-token.<host>`), and the backend holds the selected SAS as its SAS credential. The host comparison with the table location's host is case-insensitive (RFC 3986 §3.2.2). The account name is the first dot-separated label of that host, taken verbatim, because the Iceberg metadata reader compares it byte-exactly against the account in each file URI as a wrong-account guard.
* A catalog cannot downgrade the transport on its own authority. A resolved plaintext address, either a vended or CONNECTION-configured `http://` S3 endpoint or an `abfs://` ADLS location, is honoured only when the `ALLOW_HTTP` virtual-schema property is true (default false). `ALLOW_HTTP` is resolved outside the catalog crate and passed in as a plain boolean.
* Each side of a join resolves its own effective storage and backend, and the adapter never compares them at plan time. A backend difference or an ADLS storage-account difference yields distinct DataFusion registry keys. Two ADLS containers of one account collapse onto one key, and the scan's store-registration precondition refuses that case (`scan-aggregation/scan-execution-join`).
* A credential never appears in returned SQL or in an error message, except that a vended value appears in the SQL as the sealed envelope's ciphertext (`storage-access/scan-spec-credential-reference`). `redact_credentials` matches the `adls.sas-token` label by case-insensitive substring and truncates to the next delimiter. Every error path returns `Result` and never panics, because a panic in a UDF is an abnormal VM exit that kills every sibling VM of the statement part. Every error names the location's storage host, scheme, or expected config key.
* `file-planning/pushdown-planning-file-resolution` rejects an absent table location before the vended and static split, so this feature never sees one.
* See `storage-access/pushdown-planning-cloud-credentials` for SigV4 catalog signing, the Glue REST prefix, and the static-credential path.

## Scenarios

### Scenario: Vended-credentials request advertises access delegation and resolves the store address with the CONNECTION winning when set

* *GIVEN* a virtual schema whose CONNECTION credentials set `use_vended_credentials` to true
* *WHEN* the adapter issues the `loadTable` request to fetch vended credentials for an `s3://` table
* *THEN* the adapter SHALL send the `X-Iceberg-Access-Delegation: vended-credentials` request header so spec-compliant catalogs return vended credentials
* *AND* the adapter SHALL resolve the per-shard scan-spec storage `region` from the CONNECTION's `region` when that value is non-empty, and from the selected credential source's `client.region` otherwise; when NEITHER states one, the `region` SHALL be empty
* *AND* the adapter SHALL resolve the per-shard scan-spec storage `endpoint` from the CONNECTION's `endpoint` when that value is non-empty, and from the selected credential source's `s3.endpoint` otherwise; when NEITHER states one, the `endpoint` SHALL be empty
* *AND* the two SHALL be resolved INDEPENDENTLY, so a CONNECTION stating only a `region` beside a response stating only an `s3.endpoint` yields BOTH values rather than one source winning wholesale
* *AND* an S3 storage block whose `endpoint` and `region` are BOTH empty SHALL be produced successfully and MUST NOT be refused, because Databricks AWS vends short-lived credentials with no endpoint and no region field at all and the bucket's region places that store
* *AND* the adapter SHALL resolve `path_style` in THREE ordered steps: the CONNECTION's `path_style` when the CONNECTION STATES one, else the selected credential source's `s3.path-style-access` when the response states a value parseable as a boolean, else whether a store `endpoint` was RESOLVED at all under the two rules above
* *AND* "STATES one" SHALL mean the CONNECTION JSON carried a `path_style` key with a boolean value, so an ABSENT key SHALL fall through to the second step and a stated `false` SHALL WIN over a vended `true`
* *AND* the third step SHALL remain the LAST resort rather than being deleted, because `register_side_store` treats `path_style` as the gate on whether `endpoint` reaches the S3 builder
* *AND* `path_style` SHALL be resolved INDEPENDENTLY of `endpoint` and `region`
* *AND* a CONNECTION stating `path_style: false` beside a RESOLVED non-empty `endpoint` SHALL be honoured and MUST NOT be refused
* *AND* the vended region, endpoint, path-style, and keys SHALL be read from the SAME single credential source, the longest-matching `storage_credentials` entry's config, falling back to the flat `config` map only when no entry's `prefix` prefixes the location, so a CONNECTION value can override a vended value but never changes which response map a vended value is read from

### Scenario: A load answer with an empty credential prefix is refused

* *GIVEN* a catalog whose `loadTable` answer holds a `storage-credentials` entry with an empty `prefix`
* *WHEN* the adapter loads the table
* *THEN* the load SHALL fail with an error that names the table and the empty prefix
* *AND* the error MUST NOT contain any value of the entry's `config`

### Scenario: A vended S3 location that neither the catalog nor the CONNECTION places reads in its bucket's region

* *GIVEN* a vended-credentials CONNECTION that states neither `endpoint` nor `region`, over a table in an AWS S3 bucket outside `us-east-1` whose catalog vends no endpoint and no region, as Databricks on AWS does
* *WHEN* a query reads the table, or an export writes into it
* *THEN* the adapter SHALL ask S3 for the bucket's region with one unsigned request each time it loads the table, and the metadata reads, the scan, and the export's writes SHALL all address the bucket in that region, so the query returns the table's rows
* *AND* the adapter SHALL send no such request when the CONNECTION or the catalog states a `region` or an `endpoint`
* *AND* when S3 does not report the bucket's region, the query SHALL fail with an error that names the bucket and tells the operator to set `region` in the CONNECTION
* *AND* a store reached through an `endpoint` with no `region` SHALL be signed for `us-east-1`, the default region of AWS S3, and MUST NOT be signed for an empty region

### Scenario: The storage backend under vending is selected from the table location's URI scheme

* *GIVEN* a virtual schema whose CONNECTION credentials set `use_vended_credentials` to true
* *AND* a `loadTable` response whose table metadata `location` is an absolute URI
* *WHEN* the adapter resolves the effective scan storage for that table
* *THEN* the adapter SHALL select the storage backend from that location's URI scheme ALONE, mapping `s3://` and `s3a://` to the S3 backend and `abfss://` and `abfs://` to the ADLS backend
* *AND* the adapter MUST NOT consult the CONNECTION credential shape, the backend `storage_block` selected, or any virtual-schema property to make this selection, so a CONNECTION carrying static Azure credentials and a CONNECTION carrying static S3 credentials resolve to the SAME backend for the same table location
* *AND* for any other scheme, and for a location that carries no `<scheme>://` prefix at all, the adapter SHALL return a `UdfError::User` naming the unsupported scheme and MUST NOT fall back to a default backend
* *AND* an ABSENT table location SHALL never reach this selection, because `file-planning/pushdown-planning-file-resolution` rejects a `loadTable` response carrying no location BEFORE the vended/static split, a path-independent rule this feature references rather than restates, so the prohibition on substituting the CONNECTION's `warehouse` binds the non-vended path too
* *AND* that error MUST NOT contain any credential value
* *AND* the mapping SHALL be a TOTAL function over its input: every one of the four accepted schemes yields a backend and EVERY other input, including the empty string, yields a `UdfError::User`, so the catch-all branch is REQUIRED here rather than forbidden, because the match is over a scheme string and not over a `StorageBackend`
* *AND* because this site does not match on `StorageBackend`, adding a THIRD variant to that enum SHALL NOT break this site's build, and this clause states that plainly rather than claiming a compile-time guarantee it cannot deliver
* *AND* the source-level probes in `crates/lakehouse-catalog/tests/it/catalog_public_surface.rs` SHALL therefore EXTRACT the variant list from `storage.rs`'s `enum StorageBackend` source and assert that every extracted name is constructed in the shared home's production source, as specified in `storage-access/storage-backend-enum-selection`, so a third variant left unreachable from vending fails a probe instead of becoming a silent gap
* *AND* a probe holding a HARDCODED variant list SHALL NOT satisfy the preceding clause, because such a list keeps passing after a third variant is added, which is the exact silent gap the probe exists to prevent
* *AND* when the selected scheme is a plaintext one, `abfs://`, or `s3://`/`s3a://` resolving to a vended plain-`http://` endpoint, the adapter SHALL honour it only when the `ALLOW_HTTP` virtual-schema property is true, and otherwise SHALL return a `UdfError::User` naming the plaintext scheme and the `ALLOW_HTTP` property with no credential value

### Scenario: A vended-credentials request the catalog does not satisfy is a clear error

* *GIVEN* a virtual schema whose CONNECTION credentials set `use_vended_credentials` to true
* *WHEN* the adapter resolves the effective scan storage from a `loadTable` response whose selected credential source carries no usable credential for the location's backend, for an S3 location, an absent or empty-string `s3.access-key-id` or `s3.secret-access-key`; for an ADLS location, no `adls.sas-token.<host>` key whose recovered host equals the location's host under case-insensitive comparison
* *THEN* the adapter SHALL return a `UdfError::User` stating that vended credentials were requested and the catalog returned none for that location
* *AND* the adapter MUST NOT fall back to any static CONNECTION credential, because a silent fallback reads through credentials the operator believed were unused
* *AND* a usable key pair beside an EMPTY store address SHALL NOT be an error, because the CONNECTION or the bucket's region places the store, and refusing it would reject legal Databricks AWS tables
* *AND* every such error SHALL name the location's storage host or scheme and MUST NOT contain any credential value or any vended secret
* *AND* the ADLS variant of that error SHALL name the anchor's host in a position NOT preceded by an `adls.sas-token` label, because `redact_credentials` truncates everything from the end of that label to the next delimiter, so an error whose only mention of the host sits inside the expected key `adls.sas-token.<host>` reaches the operator as `adls.sas-token[REDACTED]` with both the key and the host destroyed
* *AND* that truncation of the key label SHALL be treated as intended rather than worked around, and the ADLS error text MUST still contain the anchor host AFTER redaction runs
* *AND* every such error MUST be returned as a `Result`, never raised as a panic, because a panic inside a UDF is an abnormal VM exit that makes the engine SIGKILL every sibling VM of the statement part

### Scenario: A vended Azure SAS is selected by host and carries a consistent account name

* *GIVEN* a virtual schema whose CONNECTION credentials set `use_vended_credentials` to true
* *AND* a table whose location is `abfss://<container>@<account>.dfs.core.windows.net/<path>`
* *AND* a `loadTable` response whose selected credential source carries one or more host-suffixed `adls.sas-token.<host>` keys
* *WHEN* the adapter resolves the effective scan storage for that table
* *THEN* the adapter SHALL recover `<host>` from each such key and SHALL select the ONE key whose recovered host equals the host of the table location, read as the segment after any `<container>@` userinfo and before the next `/`
* *AND* that host comparison SHALL be CASE-INSENSITIVE, because RFC 3986 §3.2.2 makes a URI host case-insensitive, the same rule this feature already applies to the scheme, so a catalog spelling the account differently from the table location names the same storage account and MUST NOT be reported as the catalog having vended none
* *AND* when the source carries both an exact-case spelling of the location's host and a case-variant one, the adapter SHALL select the EXACT spelling; when it carries only case-variant spellings, the adapter SHALL select the lexicographically smallest key, so a payload carrying case-variant keys resolves deterministically rather than by hash-map iteration order in either case
* *AND* the KEY LABEL `adls.sas-token.` SHALL still be matched exactly, because unlike the host it is a protocol key spelling with no documented case rule and the S3 arm reads its own keys exactly, relaxing one arm alone would make the two arms disagree about what a vended key is
* *AND* the adapter SHALL resolve the ADLS backend's `account_name` from that same recovered host, its first dot-separated label, which for the `<account>.dfs.core.windows.net` form is the label before `.dfs.`, so the account name and the SAS always describe one storage account
* *AND* the adapter SHALL take that label VERBATIM from the table location and MUST NOT case-fold it, because the guard it feeds compares it byte-exactly against the account parsed out of each file URI by the Iceberg metadata reader, a normalised account name would fire the wrong-account guard on the very locations it was derived from, which is why the host comparison above is relaxed while this derivation is not
* *AND* the adapter MUST NOT read `account_name`, `account_key`, or `sas_token` from the CONNECTION for this storage block, so a vended-only Azure CONNECTION that supplies none of them resolves successfully and a CONNECTION that supplies a static account key has that key ignored
* *AND* the adapter SHALL place the selected SAS into the ADLS backend's SAS credential state, which signs the Iceberg metadata reads and the scan alike
* *AND* when the recovered host carries no dot-separated label from which an account name can be read, the adapter SHALL return a `UdfError::User` naming the host and MUST NOT emit an empty `account_name`, because the account name is the wrong-account guard of the Iceberg metadata reader and an empty value matches no account
* *AND* the selected SAS MUST NOT appear in any error message, and MUST NOT appear in PLAINTEXT in the returned SQL string, only as sealed-envelope ciphertext

### Scenario: A join whose sides resolve to different storage backends is planned, not rejected

* *GIVEN* a broadcast-eligible or fallback join under ONE CONNECTION whose credentials set `use_vended_credentials` to true
* *AND* two or more involved tables whose locations do not all select the same storage backend, an `s3://` fact with an `abfss://` dimension, or two `abfss://` sides naming DIFFERENT storage accounts
* *WHEN* the adapter has resolved every side's file list and effective storage
* *THEN* the adapter SHALL plan the join and MUST NOT compare the sides' resolved storage backends at all, because each side's own backend travels with that side into the scan spec and is read through a store built from that backend (`scan-aggregation/scan-execution-join`)
* *AND* the adapter MUST NOT reject a join for a backend VARIANT difference, because the two schemes yield two DataFusion registry keys and each side's store is built by its own backend's arm, no S3 builder is ever handed an `abfss://` URI
* *AND* the adapter MUST NOT reject a join for an ADLS storage-ACCOUNT difference, because two accounts are two hosts and therefore two registry keys, each store carrying its own account name and SAS
* *AND* a join whose sides all select the SAME backend variant SHALL be planned as one join, whether or not the two sides' credentials are equal
* *AND* the ONE shape the scan cannot serve, two sides collapsing onto ONE registry key while needing DIFFERENT stores, i.e. two ADLS CONTAINERS of one storage account, SHALL be refused by the scan's own store-registration precondition and MUST NOT be restated at plan time, because that collapse is a property of the DERIVED store URLs and a plan-time copy would re-derive DataFusion's registry-key formula in a second place
* *AND* an unserveable spec SHALL therefore fail with the scan's `UdfError::User` naming both derived store URLs, and MUST NOT contain any credential value, vended secret, or SAS token
