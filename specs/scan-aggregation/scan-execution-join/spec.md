# Feature: DataFusion Scan Execution, Broadcast Join

The scan UDF executes a node-local broadcast equi-join, inner or left outer. It registers the fact side's per-shard files and the dimension side's full file list in one DataFusion session, applies the pushed projection, filter, and post-join ordering and cap, and streams the joined rows as Arrow batches through the Arrow C Data Interface. A join spec that carries aggregates emits partial aggregates of the joined rows instead.

## Background

* Only SDK `Value` types and Arrow C Data Interface structs cross the `.so` boundary.
* Both sides register from the file lists in the scan spec, the fact side from the per-shard argument and the dimension side from the common-spec join block, each against its own logical schema. The UDF holds no state and discovers no files.
* The memory pool is sized from the per-instance memory limit as on the raw-scan path, and the bounded dimension side is the hash-join build side.
* The hash join collects the whole dimension side into one hash table. A build split by hash partition hands the fact scan one key filter per partition, and Parquet statistics cannot evaluate that filter (`specs/_decision/073-change-broadcast-join-collect-left.md`).
* Statistics pruning ignores an IN-list longer than the table's Parquet `max_in_list_size`, which DataFusion defaults to 20. Every scan table sets it to the hash join's IN-list pushdown limit, so the whole pushed key set prunes.
* Storage keys and secrets never appear in an error message.
* Each side reads its files through its own storage credential, because a catalog can downscope a vended credential to the table it loaded. The fact side's storage value is the whole-spec `storage`. The dimension side's is in the join block. Each is a reference or a sealed envelope (`storage-access/scan-spec-credential-reference`), and both sides share one virtual schema and one CONNECTION.
* The post-join bounds live in the join block as `post_join_limit` and `post_join_order_by`. The shard-invariant `limit` and `order_by` mean a pre-join bound on single-table legs, and a spec without a join block carries no post-join field. Both join-block fields are additive and defaulted.
* The limit applies after the join and WHERE in the rendered SQL, and DataFusion's `push_down_limit` does not push a fetch into the inputs of a non-cross inner join. A pre-join cap would discard fact rows that match the dimension side, so the scan carries no input-side limit.
* A per-shard top-N must rank each key by the value the shard emits, which is what the Exasol wrapper ranks. A column emitted through the JSON rendering or the `CAST(... AS VARCHAR)` fallback arrives as text. An empty string arrives as NULL, because Exasol's VARCHAR has no empty string. A `NaN` in a `Float32` or `Float64` column arrives as NULL. String comparison is assumed to agree between DataFusion and Exasol, as on the single-table top-N path.

## Scenarios

### Scenario: Scan reconstitutes a join scan spec carrying two file lists

* *GIVEN* a scan invocation whose common-spec argument carries a join block (the dimension side's table root, full file list, logical schema, name mapping, its OWN storage value, the rendered join condition, and the join type) and whose per-shard argument carries the fact side's `(path, size)` file subset
* *WHEN* the scan UDF parses its two input arguments
* *THEN* the UDF SHALL reconstitute one join scan spec whose fact files come from the per-shard argument and whose dimension side and every other field come from the common spec
* *AND* the join block's storage value SHALL be a REQUIRED field with no deserialization default, so a join block that carries none fails to deserialize rather than silently reusing the whole-spec storage value
* *AND* the reconstituted spec SHALL carry TWO storage values, the fact side's as the whole-spec `storage` value and the dimension side's inside the join block, each either a connection REFERENCE or a SEALED envelope under `storage-access/scan-spec-credential-reference`, and the UDF MUST NOT read either side's files through the other's resolved backend
* *AND* a parse failure on either argument SHALL surface an error identifying scan-spec deserialization failure and MUST NOT contain any storage access key, secret key, or session token from EITHER side's backend
* *AND* the reconstituted spec MUST NOT carry any catalog identifier, because the scan UDF never contacts the catalog

### Scenario: Scan registers both tables and executes the inner equi-join

* *GIVEN* a reconstituted join scan spec
* *WHEN* the scan UDF runs for that invocation
* *THEN* the UDF SHALL register the fact side's assigned files and the dimension side's full file list as two separate tables in ONE DataFusion session, each with its declared logical schema
* *AND* the join block SHALL carry the fact relation's alias and the dimension relation's alias, and the join SQL SHALL alias each side's derived relation with its own alias from the join block, never with an alias the UDF chooses itself
* *AND* each relation SHALL keep its columns under their own uppercased names, so the pushed condition, filter, projection, and post-join ordering reference a column as a pair qualified by its relation alias, `"<alias>"."<COLUMN>"`
* *AND* a column name that both sides carry SHALL stay two distinct columns, one per relation
* *AND* the UDF SHALL resolve each projected column and each post-join sort key by its (relation alias, column) pair, MUST NOT match a column by its bare name, and SHALL choose the column's rendering and its ranking from the type it has on that relation
* *AND* the UDF SHALL emit each projected column that carries a relation alias under the output name `<alias>_<column>`, the only name in the join SQL that joins the alias and the column into one identifier, so two same-named projected columns stay distinct in the output
* *AND* the UDF SHALL register each side's table against that side's OWN RESOLVED storage backend, and the redaction set guarding a read error SHALL be the UNION of both sides' resolved secret values, because the one per-invocation resolution defines the set before either store exists
* *AND* the UDF SHALL execute an inner equi-join of the two registered tables on the rendered join condition
* *AND* the UDF MUST NOT resolve or discover any file beyond the two file lists carried in the spec
* *AND* the UDF SHALL register a side whose spec a Delta reader produced by the SAME path it registers an Iceberg-produced one, reading only the neutral logical schema and file list carried in the spec

### Scenario: A post-join ordering and cap bound each join shard to its own top-N over the joined output

* *GIVEN* a join scan spec whose join block carries a post-join ordering (one or more sort keys, each with a column, a direction, and a NULL placement) and a post-join cap `n`
* *WHEN* the scan UDF runs
* *THEN* the UDF SHALL emit exactly `n` joined rows that satisfy both the join condition and the filter, or every such row when the shard yields fewer than `n`, and no omitted joined row SHALL outrank an emitted row under the keys in order, each with its direction and NULL placement
* *AND* the ordering and the cap SHALL apply AFTER the join and its WHERE, and the executed plan MUST NOT carry a sort or a fetch below the join node on either input
* *AND* the bounded sort SHALL be a top-N that retains only `n` rows rather than a full sort of the shard's joined rows
* *AND* the UDF SHALL read the ordering from the join block and MUST NOT consult the spec's shard-invariant order-by field on this path

### Scenario: A join shard ranks each sort key by the value it emits

* *GIVEN* a join scan spec whose join block carries a post-join ordering and a post-join cap
* *WHEN* the scan UDF ranks the joined rows for its local top-N
* *THEN* the UDF SHALL rank the rows exactly as the Exasol-side wrapper ranks the emitted rows, so the shard's local top-N keeps every row of that shard that the wrapper's global top-N selects
* *AND* a key column the scan emits through the JSON rendering or the `CAST(... AS VARCHAR)` fallback SHALL rank by that emitted text, not by its native value
* *AND* an emitted empty string SHALL rank as NULL, placed by the key's NULL placement
* *AND* a `NaN` in a `Float32` or `Float64` key SHALL rank as NULL, placed by the key's NULL placement

### Scenario: Join projection, filter, and LIMIT are applied and rows streamed through the Arrow C Data Interface

* *GIVEN* a join scan spec carrying a projection spanning both sides, an optional filter, and an optional post-join row cap `n` and post-join ordering carried in its JOIN BLOCK
* *WHEN* the scan UDF runs
* *THEN* the UDF SHALL emit only the projected join-output columns, in spec order, for rows satisfying both the join condition and the filter
* *AND* the UDF SHALL emit no more rows than the cap when one is carried, reading it from the join block and MUST NOT consult the spec's shard-invariant row-limit field on this path
* *AND* a join spec whose serialized join block omits the cap, the ordering, or both SHALL deserialize with no cap and no ordering and behave exactly as an unlimited, unordered join scan, so a spec without these fields stays valid
* *AND* a join block whose post-join ordering is empty SHALL serialize without the ordering key, so a broadcast plan that carries no per-shard ordering keeps its encoding
* *AND* the cap SHALL bound JOINED OUTPUT rows and MUST NOT bound either side's scanned input rows, so for a fixture whose first `n` fact rows match no dimension row the UDF SHALL still emit `n` joined rows rather than zero
* *AND* the UDF MUST NOT register either side with an input-side fetch, and the executed plan MUST NOT carry a limit below the join node on either input
* *AND* the UDF SHALL emit each result batch via the SDK Arrow-batch emit path (`emit_batch`), fetching one batch, emitting it, and dropping it before the next, never materializing the entire joined result set
* *AND* no typed Arrow value SHALL cross the `.so` boundary, only the exported C Data Interface array and schema structs

### Scenario: A join scan spec that carries aggregates emits partial aggregates of the joined rows

* *GIVEN* a join scan spec that carries aggregates, with or without group keys, and an empty projection
* *AND* each group key and each aggregate argument names its column as a pair qualified by its relation alias, `"<alias>"."<COLUMN>"`
* *WHEN* the scan UDF runs
* *THEN* the UDF SHALL aggregate the rows of the two tables joined on the join condition, after the filter
* *AND* with group keys the UDF SHALL emit one row per group of its joined rows, the group keys first and then each aggregate's partial columns (`scan-aggregation/scan-execution-grouped-agg`)
* *AND* without group keys the UDF SHALL emit exactly one row (`scan-aggregation/scan-execution-partial-agg`)
* *AND* a fact row that matches no dimension row SHALL count in no group
* *AND* the UDF MUST NOT emit a joined row

### Scenario: The bounded dimension side is the hash-join build side

* *GIVEN* a join scan spec whose dimension side is below the broadcast threshold and whose fact side is a large sharded subset
* *WHEN* the scan UDF plans the join
* *THEN* the join SHALL build its hash table on the bounded dimension side and probe with the fact side, so per-instance memory is bounded by the dimension side rather than the fact shard
* *AND* the join SHALL collect the whole dimension side into ONE hash table, never one hash table per hash partition, at any target partition count
* *AND* the DataFusion memory pool SHALL be sized from the per-instance memory limit exactly as on the raw-scan path

### Scenario: The fact scan skips row groups that no dimension join key matches

* *GIVEN* a join scan spec whose fact file holds row groups that each cover a narrow join-key range, and whose dimension side keeps a few join keys after its filter
* *WHEN* the scan UDF runs
* *THEN* the fact scan SHALL receive the dimension side's join-key bounds as a filter once the hash table is built, plus its key set when the dimension side holds at most 150 distinct join keys (DataFusion's IN-list pushdown limit)
* *AND* the fact scan SHALL skip, on Parquet statistics, every row group whose key range lies outside those bounds
* *AND* for a join on one plain-column key, when the key set reaches the fact scan, the fact scan SHALL also skip every row group whose key range holds none of those keys, at any key count up to that limit
* *AND* for a join on several keys, the fact scan SHALL skip every row group that lies outside the bounds of any one key column, and MAY read a row group whose key ranges each hold some dimension key although no dimension key tuple matches, because DataFusion delivers that key set as one `struct(...) IN (...)` filter, which Parquet statistics cannot evaluate
* *AND* the joined rows SHALL be exactly the inner join's rows, including when the filtered dimension side is empty, no key matches, a join key is NULL, every fact key matches, the filter constrains the join key, the join has several keys, or a key compares an expression

### Scenario: Scan reports a clear error when an assigned join file is unreadable

* *GIVEN* a join scan spec referencing a fact-side or dimension-side file that cannot be read from object storage
* *WHEN* the scan UDF runs
* *THEN* the UDF SHALL return an error identifying that the assigned data could not be read
* *AND* the error message MUST NOT contain a storage access key, secret key, session token, or SAS token from EITHER side's storage backend, because one message can be produced while either side's credential is in scope
* *AND* a dimension-side read that the dimension side's own credential is not authorised to perform SHALL surface as that same read error rather than as a wrong-rows result

### Scenario: Scan executes a left outer join that keeps every fact row

* *GIVEN* a reconstituted join scan spec whose join block carries `"join_type": "left_outer"`
* *WHEN* the scan UDF runs for that invocation
* *THEN* the UDF SHALL emit every row of its assigned fact files that passes the spec's filter, joined to each dimension row the rendered join condition matches, and once with every dimension column NULL when it matches none
* *AND* a conjunct of the join condition that reads one side only MUST NOT drop a fact row
* *AND* the spec's filter, post-join ordering and cap, and aggregates SHALL apply to the joined rows, the NULL-filled ones included
* *AND* the bounded dimension side SHALL stay the one collected hash-join build side
* *AND* the fact scan MUST NOT skip a row group because no dimension join key matches it
* *AND* a join block whose `join_type` is `inner` SHALL execute as before
