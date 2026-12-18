use crate::types::exasol_type::ExasolType;
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashSet};
use vs_expression::{CompareOp, Expr};

use super::super::request::{JoinKind, OutputContract};
use super::super::support::ColumnTypes;
use super::attribution::JoinLegs;
use super::condition_filters::join_key_legs;
use super::null_padding::{has_outer_join, pads};
use super::plan::{JoinPlan, LegGroup, exasol_runs_tail};
use super::planning::JoinNode;
use super::rendering::{fan_out_holds, leg_columns_named_in, place_conditions};

/// One top-level conjunct of the WHERE, and whether the scan renders it.
pub(super) struct WhereConjunct<'a> {
    pub tree: &'a Expr,
    pub renders: bool,
}

/// What the grouping judges, per leg and for the request. Nothing rendered: a render decline is
/// the renderer's, and it takes the next pair.
pub(super) struct JoinGraph<'a> {
    pub legs: &'a JoinLegs,
    /// Per leg, its file bytes after its own pruning.
    pub bytes: &'a [u64],
    /// Per leg, its declared columns.
    pub columns: &'a [&'a ColumnTypes],
    /// Every join node, the filters of its condition already moved to WHERE where they may.
    pub nodes: &'a [JoinNode],
    pub conjuncts: &'a [WhereConjunct<'a>],
    /// The select list, `GROUP BY`, `HAVING`, and `ORDER BY`.
    pub above: &'a [&'a Expr],
    pub output: &'a OutputContract,
    /// The request aggregates, groups, or carries a HAVING.
    pub aggregates: bool,
    /// The request's group keys when the shards of a broadcast pair aggregate for it.
    pub shard_keys: Option<&'a [Expr]>,
    pub max_bytes: u64,
}

/// Groups the legs: the eligible pairs that a join key joins, as broadcast fan-outs, best first.
/// The renderer broadcasts the first that renders.
pub(super) fn group_legs(graph: &JoinGraph<'_>) -> Vec<LegGroup> {
    let mut ranked: Vec<LegGroup> = candidate_pairs(graph)
        .into_iter()
        .filter_map(|(a, b)| pair_roles(graph, a, b))
        .filter(|pair| eligible(graph, pair))
        .collect();
    ranked.sort_by_key(|pair| {
        let (fact, dimension) = (pair.sharded, pair.broadcast[0]);
        (
            Reverse(has_own_filter(graph, dimension)),
            Reverse(graph.bytes[fact]),
            graph.bytes[dimension],
            pair.legs(),
        )
    });
    ranked
}

fn candidate_pairs(graph: &JoinGraph<'_>) -> BTreeSet<(usize, usize)> {
    graph
        .nodes
        .iter()
        .flat_map(|node| node.condition.conjuncts())
        .filter_map(|conjunct| join_key_legs(conjunct, graph.legs))
        .collect()
}

/// The smaller leg by bytes is the dimension. On a tie the first leg in FROM-tree order is, so
/// the choice of the sharded leg is deterministic.
///
/// Beside an outer join the tree keeps its shape, so only the node that joins exactly `a` and `b`
/// is a pair, and only when its condition reads no other leg and no other node NULL-pads `a` or
/// `b`: the pair's scan filters after its own join and before every other. A left outer node
/// broadcasts the leg it pads, whatever the sizes, because only a shard that holds every row of
/// that leg can tell that a row of the other has no match.
fn pair_roles(graph: &JoinGraph<'_>, a: usize, b: usize) -> Option<LegGroup> {
    let by_size = match graph.bytes[a] <= graph.bytes[b] {
        true => LegGroup::pair(b, a),
        false => LegGroup::pair(a, b),
    };
    if !has_outer_join(graph.nodes) {
        return Some(by_size);
    }
    let own = graph
        .nodes
        .iter()
        .find(|node| node.left == (a..a + 1) && node.right == (b..b + 1))?;
    let reads_only_the_pair = graph
        .legs
        .legs_referenced(&own.condition)
        .iter()
        .all(|&leg| leg == a || leg == b);
    let padded_elsewhere = graph
        .nodes
        .iter()
        .any(|node| node != own && (pads(node, a) || pads(node, b)));
    if !reads_only_the_pair || padded_elsewhere {
        return None;
    }
    match own.kind {
        JoinKind::Inner => Some(by_size),
        JoinKind::LeftOuter => Some(LegGroup::left_outer_pair(a, b)),
        JoinKind::RightOuter | JoinKind::FullOuter => None,
    }
}

fn has_own_filter(graph: &JoinGraph<'_>, leg: usize) -> bool {
    graph.conjuncts.iter().any(|conjunct| {
        conjunct.renders && fan_out_holds(graph.legs, &LegGroup::plain(leg), conjunct.tree)
    })
}

/// The dimension is within `JOIN_BROADCAST_MAX_BYTES`, and every column Exasol reads of it over
/// the pair is width-bounded when the pair emits up to one row per joined row and Exasol
/// aggregates those rows, joins them with another leg, or filters them.
fn eligible(graph: &JoinGraph<'_>, pair: &LegGroup) -> bool {
    let dimension = pair.broadcast[0];
    let plan = JoinPlan::broadcasting(graph.bytes.len(), pair);
    let declined = graph.conjuncts.iter().any(|conjunct| !conjunct.renders);
    // Shards that group by the dimension alone emit at most one row per dimension row (#632).
    let shards_bound_rows = graph.shard_keys.is_some_and(|keys| {
        let legs = keys.iter().flat_map(|key| graph.legs.legs_referenced(key));
        legs.into_iter().all(|leg| leg == dimension)
    });
    let aggregates = graph.aggregates && !shards_bound_rows;
    graph.bytes[dimension] <= graph.max_bytes
        && (!exasol_runs_tail(plan.fan_outs().len(), aggregates, declined)
            || width_bounded(graph, dimension, &dimension_reads(graph, &plan, dimension)))
}

/// The dimension columns Exasol reads over `plan`: those of the clauses above it, of the join
/// conditions the pair's scan does not run, and of the conjuncts left for Exasol's WHERE.
fn dimension_reads(graph: &JoinGraph<'_>, plan: &JoinPlan, dimension: usize) -> ColumnTypes {
    if *graph.output == OutputContract::WholeRow {
        return graph.columns[dimension].narrowed(|_| true);
    }
    let filter = Expr::conjoin(graph.conjuncts.iter().map(|c| c.tree.clone()).collect());
    // Row filters run in the scans or the pair's condition, so Exasol reads none of their columns.
    let placed = place_conditions(filter.as_ref(), graph.nodes, graph.legs, plan, &[]);
    let declined = graph
        .conjuncts
        .iter()
        .filter(|conjunct| !conjunct.renders)
        .map(|conjunct| conjunct.tree);
    leg_columns_named_in(
        graph
            .above
            .iter()
            .copied()
            .chain(placed.on.iter().flatten())
            .chain(&placed.residual)
            .chain(declined),
        graph.legs,
        dimension,
        graph.columns[dimension],
    )
}

/// The fan-out repeats each read column once per joined row. Only a fixed-width type or a
/// literal-bounding WHERE conjunct keeps such a column narrow.
fn width_bounded(graph: &JoinGraph<'_>, dimension: usize, read: &ColumnTypes) -> bool {
    let bounded_text = literal_bounded_columns(graph, dimension);
    read.iter().all(|(column, column_type)| {
        matches!(
            column_type.exa_type,
            ExasolType::Boolean
                | ExasolType::Decimal(_)
                | ExasolType::DoublePrecision
                | ExasolType::Date
                | ExasolType::Timestamp { .. }
        ) || (column_type.exa_type.is_character() && bounded_text.contains(&column.name))
    })
}

/// Leg `leg`'s columns that a top-level WHERE conjunct the scan renders, `col = 'x'` or
/// `col IN ('x', 'y')`, limits to string literals. Exasol applies a declined one only after the
/// fan-out has emitted the column, so it bounds nothing.
fn literal_bounded_columns(graph: &JoinGraph<'_>, leg: usize) -> HashSet<String> {
    let is_literal = |node: &Expr| node.as_string_literal().is_some();
    let leg_column = |node: &Expr| {
        node.as_column()
            .filter(|column| graph.legs.leg(column) == leg)
            .map(|column| column.ascii_upper_name())
    };
    graph
        .conjuncts
        .iter()
        .filter(|conjunct| conjunct.renders)
        .filter_map(|conjunct| match conjunct.tree {
            Expr::Compare {
                op: CompareOp::Equal,
                left,
                right,
            } => {
                if is_literal(right) {
                    leg_column(left)
                } else if is_literal(left) {
                    leg_column(right)
                } else {
                    None
                }
            }
            Expr::InList { expression, values } => {
                if values.is_empty() || !values.iter().all(is_literal) {
                    return None;
                }
                leg_column(expression)
            }
            _ => None,
        })
        .collect()
}

#[cfg(test)]
#[path = "broadcast_policy_tests.rs"]
mod tests;
