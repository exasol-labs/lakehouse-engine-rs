# Feature: Pushdown Planning, Unified Unaccelerated Join Fallback

A join with no eligible broadcast pair scans each involved table through its own sharded fan-out subquery (a nested `LAKEHOUSE_DISTRIBUTE_FILES` distributor over an ungrouped `LAKEHOUSE_SCAN` SCALAR EMIT UDF) and rebuilds the join in Exasol's core engine, as a left-to-right `INNER JOIN ... ON` chain for an all-inner join tree and node by node once the tree holds an outer join, with leg-local `WHERE` conjuncts pushed into each leg. A join with a broadcast pair (`pushdown-joins/pushdown-planning-join`) replaces the pair's two fan-outs with one and renders its other legs, its Exasol join chain, and its Exasol `WHERE` the same way.

## Background

* The N-scan is the join plan in which no leg is broadcast. It serves all N >= 2 legs, and a join with a broadcast pair differs from it only in the pair's fan-out.
* A leg is one occurrence of a table in the FROM tree, and column-to-leg attribution is owned by `pushdown-joins/pushdown-planning-join-fallback-self-join`. Legs are numbered in the FROM tree's left-to-right traversal order, and subquery aliases follow that order.
* The adapter advertises `JOIN`, `JOIN_TYPE_INNER`, `JOIN_TYPE_LEFT_OUTER`, and `JOIN_CONDITION_EQUI` with no per-query opt-out, and Exasol never re-plans on an adapter error. Every advertised join shape must therefore render by broadcast or by this fallback. Exasol pushes only those inner and left outer equi-joins, and the Exasol dialect renders every condition and clause Exasol sends, so the fallback has no join shape to refuse.
* The wrapper has four entry points: an equi-join of N >= 2 legs, a grouped request that did not decompose into the partial/merge shape, a single-group request with more than one `COUNT(DISTINCT)` or a distinct mixed with an ordinary aggregate (`pushdown-aggregates/pushdown-planning-count-distinct`), and a row scan whose derived projection was widened. All four render `ORDER BY`, `LIMIT`, and `OFFSET` alike.
* A top-level WHERE conjunct reaches a fan-out only if every leg it reads lies in that fan-out and the scan renders it against those legs' own column types (`pushdown-types/pushdown-planning-scan-text-conversion`). Every other conjunct is residual and lands in the outer wrapper's `WHERE`, and the leg and residual sets are exact complements (`pushdown/pushdown-declined-filter-self-apply`). An absent residual set emits no `WHERE`, and any other renders through the qualified Exasol-dialect render as it is.

## Scenarios

### Scenario: Join above the broadcast threshold falls back to the unified unaccelerated wrapper

* *GIVEN* an inner equi-join `pushdown` request over two involved tables whose smaller side exceeds the broadcast threshold
* *WHEN* the adapter builds the scan-driving SQL
* *THEN* the adapter SHALL emit SQL through the SINGLE unified N-scan fallback renderer with N = 2, scanning each table independently through its own nested-distributor + scalar-scan fan-out subquery and reconstructing the inner join over both subquery results with an `INNER JOIN … ON` chain in Exasol's core engine
* *AND* the two-involved-table case SHALL use the identical fallback code path as the three-or-more-table case, differing only in the number of scanned sides
* *AND* the returned result SHALL equal the result of the same inner equi-join evaluated on a single node
* *AND* the adapter MUST NOT push either side's rows through a broadcast replication for this shape

### Scenario: A join outside the broadcast contract is declined safely

* *GIVEN* a `pushdown` request whose `from` clause is a join
* *WHEN* no pair of its legs is broadcast, because every pair's dimension is above threshold or reads a dimension column that is not width-bounded where the width rule applies, or the scan cannot render any eligible pair's join keys or emitted columns
* *THEN* the adapter SHALL NOT emit a broadcast plan for that request
* *AND* the adapter SHALL instead emit one fan-out per leg, joined by Exasol's `INNER JOIN … ON` chain (N ≥ 2 legs, the two-leg case being N = 2), so Exasol's core engine produces the correct result
* *AND* a conjunct of the join condition beside its join equalities SHALL keep the request off the broadcast path only where the same conjunct written in WHERE would, because the adapter plans it as a WHERE conjunct (`pushdown-joins/pushdown-planning-join-condition-filters`)
* *AND* spanning more than two legs SHALL by itself NEVER be a reason to return an error or to withhold the broadcast
* *AND* the adapter SHALL return a HARD error, a client-facing `F-UDF-CL-RUST-9001`, NOT a request that Exasol retries natively (Exasol does not re-plan on an adapter error), ONLY when an involved table carries no readable identifier note
* *AND* the adapter MUST NOT emit any scan spec that would compute a different result than single-node evaluation

### Scenario: A three-or-more-table inner join falls back to an N-scan unaccelerated wrapper

* *GIVEN* a `pushdown` request whose `from` clause is a nested inner-join tree over three or more leaves, every join node of which is inner
* *AND* no pair of its legs is eligible for broadcast (`pushdown-joins/pushdown-planning-join`)
* *WHEN* Exasol sends the `pushdown` request
* *THEN* the adapter SHALL NOT return an error and SHALL NOT emit a broadcast plan for that request
* *AND* the adapter SHALL emit the same SQL shape as for the two-leg (N = 2) case, differing only in the number of legs
* *AND* the adapter SHALL resolve each leg's Iceberg snapshot, data-file list, and logical schema exactly once, recovering each leg's original-cased Iceberg identifier from the schema-metadata mapping by its involved-table name, and SHALL treat an involved table absent from the mapping as the same stale-virtual-schema hard error the single-table path reports
* *AND* the adapter SHALL emit SQL that scans EACH leg independently through its own nested-distributor + scalar-scan fan-out subquery and reconstructs the original inner join over all N subquery results with a left-to-right `INNER JOIN … ON` chain in Exasol's core engine, each join condition attached to the `ON` of the join point at which every LEG it references is in scope
* *AND* every join condition, WHERE filter, select-list item, GROUP BY, HAVING, and ORDER BY the wrapper renders SHALL use table-qualified column references resolved to each `column` node's own LEG, so the wrapper is correct whether or not any two legs share a column name AND whether or not any two legs are the same table
* *AND* the returned result SHALL equal, as an order-independent multiset, the result of the same inner join evaluated on a single node
* *AND* the adapter MUST NOT read any leg's Parquet row data, and only file-level metadata crosses into each leg's scan spec

### Scenario: Join conditions attach greedily by LEG set and leg-local filters push into each leg

* *GIVEN* a unified unaccelerated fallback over N ≥ 2 legs with a set of join conditions and a WHERE filter
* *WHEN* the adapter renders the `INNER JOIN … ON` chain
* *THEN* the adapter SHALL attach each join condition to the earliest join point in the left-to-right chain at which every LEG the condition references is in scope, deciding scope by the SET of LEG INDEXES the condition touches, NEVER by column name, so shared column names across legs stay correctly qualified
* *AND* a join point at which no not-yet-attached condition becomes resolvable SHALL be rendered with `ON 1=1`
* *AND* a top-level WHERE conjunct SHALL be pushed INTO a leg's fan-out as a DataFusion filter if and only if it references only that ONE LEG AND the scan translator renders it against THAT LEG's own column metadata
* *AND* the screen SHALL run PER LEG and PER CONJUNCT, AFTER leg-local attribution, and MUST NOT be folded into the pre-attribution syntactic screen, because two N-scan legs MAY declare the same column name with different Exasol types and only the owning leg's metadata resolves it correctly
* *AND* every OTHER conjunct SHALL be RESIDUAL and remain in the outer wrapper's `WHERE`: cross-leg, OR-spanning, column-free, leg-local-but-unrenderable, or leg-local-but-declined
* *AND* each leg's fan-out SHALL emit only the columns that a join condition, a residual conjunct, or another clause of the request names, so a column that only a conjunct pushed into that leg names is not emitted
* *AND* the partition SHALL stay total and disjoint under the added condition, so no conjunct is dropped and none is applied twice
* *AND* a decline SHALL cost only the offending CONJUNCT's leg pushdown, so the same leg's other leg-local conjuncts SHALL still be pushed into its fan-out
* *AND* each leg-local conjunct SHALL be rendered exactly once, against its leg's column types, and the leg's filter SHALL be the conjunction of the accepted conjuncts' rendered SQL, so no second render can decline it
* *AND* each leg's Iceberg manifest-pruning predicate SHALL keep every conjunct attributed to THAT LEG in its RAW form, declined or not, so no decline SHALL change which files are opened, and a conjunct attributed to a DIFFERENT leg of the same table MUST NOT reach it
* *AND* the residual conjunct the outer wrapper renders SHALL be the RAW conjunct in the Exasol dialect, so Exasol applies its own conversions with the session's settings
* *AND* a residual set that is a lone `TRUE` conjunct SHALL render as the outer `WHERE (TRUE)` and SHALL NOT error, because Exasol keeps the `TRUE` that a folded `'' IS NULL` leaves in a conjunction
* *AND* an N-scan request in which no table occurs twice and whose filter has no declined conjunct SHALL emit the SQL that the golden-SQL fixtures pin for that shape
* *AND* the returned result SHALL equal the result of the same inner join evaluated on a single node, for any assignment of conditions to join points

### Scenario: Generated SQL carries a credential reference, not a credential

* *GIVEN* a pushdown request through this feature's path
* *WHEN* the adapter generates the pushdown SQL
* *THEN* the credential-reference guarantee of `storage-access/scan-spec-credential-reference` SHALL apply, so no credential value appears in generated SQL or error messages

### Scenario: Each join leg resolves its catalog identifier from its own identifier note

* *GIVEN* a join `pushdown` request whose `involvedTables` carries `CUSTOMER` and `ORDERS`, whose identifier notes name `lh.customer` and `lh.orders`
* *WHEN* the adapter plans the join
* *THEN* each leg SHALL take its catalog identifier from the identifier note of the `involvedTables` entry whose `name` equals the leg's table name
* *AND* every leg of a self-join, for which Exasol lists the table once per leg, SHALL resolve to the same catalog identifier
* *AND* a leg without a readable identifier note SHALL fail the request with the error of `file-planning/pushdown-planning-file-resolution`, and the adapter MUST NOT plan the join as a different shape

### Scenario: A join tree with an outer join is rendered node by node

* *GIVEN* a join `pushdown` request whose join tree holds a join that is not inner, such as `a LEFT JOIN b ON …`, `a JOIN b ON … LEFT JOIN c ON …`, or `a JOIN (b LEFT JOIN c ON …) ON …`
* *WHEN* the adapter renders the fan-outs' join in Exasol SQL
* *THEN* the adapter SHALL render the request's join tree node by node, each node with its own join type (`INNER JOIN`, `LEFT OUTER JOIN`) and its WHOLE condition as its `ON`, and a node's right side that is itself a join in parentheses
* *AND* the adapter MUST NOT attach a condition to another join point than its own node's, because a condition that reads a null-supplying leg, such as `a JOIN (b LEFT JOIN c ON b.k = c.k) ON a.k = COALESCE(c.k, b.k)`, has no join point in a chain that returns the same rows
* *AND* a fan-out that is a broadcast pair SHALL stand in the tree for the node that joins its two legs (`pushdown-joins/pushdown-planning-join-multi-way`)
* *AND* the fan-out of a null-supplying leg SHALL carry no WHERE conjunct as its filter and its files MUST NOT be pruned by a WHERE conjunct, and every WHERE conjunct that reads a null-supplying leg outside a broadcast pair SHALL be applied in the outer wrapper's `WHERE`
* *AND* the only filter of such a fan-out SHALL be the one its own left outer join's `ON` gives it (`pushdown-joins/pushdown-planning-join-condition-filters`)
* *AND* a WHERE conjunct that reads only a leg that no outer join's null-supplying side holds SHALL still be pushed into that leg's fan-out and prune its files
* *AND* an all-inner join tree SHALL keep the `INNER JOIN … ON` chain unchanged
* *AND* the returned rows SHALL equal native Exasol evaluation of the same query, for each example above, an outer `ON` that reads three legs, a WHERE conjunct on a null-supplying leg, and an aggregate over the join

### Scenario: An empty null-supplying leg keeps every row of the preserved side

* *GIVEN* a join `pushdown` request with a leg that has no data files
* *WHEN* the adapter plans the request
* *THEN* the request SHALL return the shape-correct empty result (`file-planning/pushdown-planning-empty-result`) only when the leg lies in no outer join's null-supplying side, such as the preserved leg of a left outer join or any leg of an all-inner join
* *AND* a leg without data files that lies in a null-supplying side SHALL be rendered as a relation of no rows that carries the columns and types its fan-out would emit, with no `LAKEHOUSE_SCAN` call, and the join SHALL be rendered around it
* *AND* such a leg MUST NOT be the dimension of a broadcast pair
* *AND* the returned rows SHALL equal native Exasol evaluation of the same query: every row of the preserved side, its null-supplying columns NULL, also under `WHERE <null-supplying column> IS NULL` and under `COUNT`
