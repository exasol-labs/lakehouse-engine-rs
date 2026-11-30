# Decisions: add-pushdown-left-outer-join

## ADR: Beside an outer join a broadcast pair is one join node, and the join tree is never regrouped

**ID:** outer-join-broadcast-pair-is-one-join-node
**Plan:** add-pushdown-left-outer-join
**Status:** Accepted

### Context

In an all-inner join tree any two legs that a join key joins can share one fan-out, because inner joins regroup freely. A tree with an outer join regroups only under rules that depend on the join types and on what each `ON` reads, and a wrong regrouping changes which rows are NULL-padded.

### Decision

Once a join tree holds an outer join, two legs are a broadcast pair only when one node joins exactly those two, and Exasol joins the fan-outs as the request's tree, each node with its own join type and whole `ON`. A left outer pair broadcasts its null-supplying leg.

### Options Considered

| Option | Verdict |
|--------|---------|
| A pair is one node that joins exactly two legs | ✓ Chosen: the pair's scan returns that node's rows, so the plan regroups nothing |
| A pair is any two legs that a join key joins, when the outer `ON` reads only those two, such as `a` and `c` in `f JOIN a ON … LEFT JOIN c ON a.k = c.k` | ✗ Rejected: each combination of join types needs its own regrouping rule, and no such plan was compared with native Exasol |

### Consequences

- `a JOIN b ON … LEFT JOIN c ON a.k = c.k` broadcasts `a` and `b` or nothing, never `a` and `c`.
- Broadcasting a pair that no single node joins needs a regrouping rule per join-type combination, each compared with native Exasol.
- A right or full outer node renders in Exasol SQL with its own join type, and no pair over one is broadcast. Neither join type is advertised.
