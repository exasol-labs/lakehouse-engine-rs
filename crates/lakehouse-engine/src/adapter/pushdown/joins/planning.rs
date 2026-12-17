use crate::adapter::table_identity::read_identifier;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::TableIdentifier;
use std::collections::BTreeSet;
use std::ops::Range;
use vs_expression::Expr;

use super::super::ResolvedScan;
use super::super::request::{AdapterRequest, FromClause, JoinKind, PushdownRequest};
use super::super::scan_resolution::TableScanResolver;
use super::super::support::{ColumnTypes, InvolvedColumns, involved_columns};
use super::super::topn::{ParsedSortKey, parse_sort_key_element};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct JoinLeaf {
    pub table_name: String,
    /// Verbatim (Exasol does not fold it). `None` when absent: Exasol omits the key, and an
    /// alias-less occurrence is a distinct leg identity.
    pub table_alias: Option<String>,
    /// Original-cased catalog identifier from the identifier note of the leg's involved table.
    pub table_identifier: TableIdentifier,
}

/// One join node of the FROM tree, with the legs of each of its sides.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct JoinNode {
    pub kind: JoinKind,
    pub condition: Expr,
    pub left: Range<usize>,
    pub right: Range<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DetectedJoin {
    /// Stable left-to-right tree order.
    pub tables: Vec<JoinLeaf>,
    /// Post-order.
    pub nodes: Vec<JoinNode>,
}

impl DetectedJoin {
    /// Every node's condition in post-order. The N-scan AND-conjoins them along its chain, which
    /// is order-agnostic for an all-inner join only.
    pub(crate) fn conditions(&self) -> impl Iterator<Item = &Expr> {
        self.nodes.iter().map(|node| &node.condition)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum JoinShape {
    NotAJoin,
    Join(DetectedJoin),
}

/// Leaves in left-to-right order, nodes in post-order. A leaf without `alias` is an alias-less
/// occurrence, a leg identity of its own. Exasol pushes only the join types the adapter
/// advertises, each node with both sides and a condition.
fn collect_join_tree(
    node: &FromClause,
    leaves: &mut Vec<(String, Option<String>)>,
    nodes: &mut Vec<JoinNode>,
) {
    match node {
        FromClause::Join {
            kind,
            left,
            right,
            condition,
        } => {
            let start = leaves.len();
            collect_join_tree(left, leaves, nodes);
            let middle = leaves.len();
            collect_join_tree(right, leaves, nodes);
            nodes.push(JoinNode {
                kind: *kind,
                condition: condition.clone(),
                left: start..middle,
                right: middle..leaves.len(),
            });
        }
        FromClause::Table { name, alias } => leaves.push((name.clone(), alias.clone())),
    }
}

/// No equi-condition gate here: only broadcast eligibility (in `broadcast_policy`) requires one;
/// the N-scan fallback renders any inner condition. A leaf without a readable identifier note is
/// the same stale-schema condition the single-table path reports, so a hard `Err`.
pub(crate) fn detect_join(
    request: &AdapterRequest,
    pushdown: &PushdownRequest,
) -> Result<JoinShape, UdfError> {
    let Some(from @ FromClause::Join { .. }) = pushdown.from() else {
        return Ok(JoinShape::NotAJoin);
    };

    let mut leaves = Vec::new();
    let mut nodes = Vec::new();
    collect_join_tree(from, &mut leaves, &mut nodes);

    let mut tables = Vec::with_capacity(leaves.len());
    for (table_name, table_alias) in leaves {
        let table_identifier = read_identifier(request, &table_name)?;
        tables.push(JoinLeaf {
            table_name,
            table_alias,
            table_identifier,
        });
    }

    Ok(JoinShape::Join(DetectedJoin { tables, nodes }))
}

/// Resolved once per query in the VS layer, never per shard. `total_bytes` sums the
/// resolved file sizes (manifest, Delta `add`, or listing; no Parquet read) and is what the
/// broadcast threshold is evaluated against.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ResolvedJoinSide {
    pub table_name: String,
    pub table_identifier: String,
    /// Per side, never merged: files carry their own delete mechanisms, and a refused column
    /// belongs to the table that raised it.
    pub scan: ResolvedScan,
    pub total_bytes: u64,
    /// Unqualified.
    pub column_types: ColumnTypes,
}

impl ResolvedJoinSide {
    /// Saturating sum: an overflowing total clamps to `u64::MAX`, i.e. over any threshold.
    pub(super) fn new(
        table_name: String,
        table_identifier: String,
        scan: ResolvedScan,
        column_types: ColumnTypes,
    ) -> Self {
        let total_bytes = scan
            .files
            .iter()
            .fold(0u64, |acc, entry| acc.saturating_add(entry.size));
        Self {
            table_name,
            table_identifier,
            scan,
            total_bytes,
            column_types,
        }
    }
}

/// All sides share one per-request `resolver`, so a join costs no more catalog auth
/// round-trips than a single scan. `filter` is the leg-local sub-predicate
/// ([`super::rendering::fan_out_filter`]), which a NULL-padded leg never gets. Returns the side
/// with the distinct count of each of `statistics_columns`.
pub(super) async fn resolve_one_join_side(
    table_name: &str,
    table_identifier: &TableIdentifier,
    resolver: &TableScanResolver<'_>,
    filter: Option<&Expr>,
    involved: &InvolvedColumns<'_>,
    statistics_columns: &BTreeSet<String>,
) -> Result<(ResolvedJoinSide, Vec<Option<u64>>), UdfError> {
    let (resolved, column_types) = resolver.resolve(table_identifier, filter, involved).await?;
    let counts = resolver
        .distinct_counts(table_identifier, &resolved, statistics_columns)
        .await?;
    let side = ResolvedJoinSide::new(
        table_name.to_string(),
        table_identifier.name.clone(),
        resolved,
        column_types,
    );
    Ok((side, counts))
}

/// One leg's column types and notes from the same pass.
pub(in super::super) fn involved_table<'r>(
    request: &'r AdapterRequest,
    table_name: &str,
) -> InvolvedColumns<'r> {
    involved_columns(request.involved_table(table_name))
}

/// The window of a request that does not aggregate. [`Self::BroadcastUnservable`] falls through
/// to the fallback, never an error.
#[derive(Debug, Clone, PartialEq)]
pub(in super::super) enum JoinWindowPlan {
    Unbounded,
    /// The cap composes: each shard truncates at `n` and the merge truncates again.
    BareLimit(u64),
    /// [`place_broadcast_window`] decides whether this lands on the join block, an outer
    /// wrapper, or both.
    Ordered {
        keys: Vec<ParsedSortKey>,
        limit: Option<u64>,
        offset: u64,
    },
    BroadcastUnservable,
}

/// Whether the projection can bind an `Ordered` key is decided at construction, once the broadcast
/// render has built that projection. An aggregating request never reaches here: Exasol renders
/// its window over the fan-out.
pub(super) fn classify_join_window(pushdown: &PushdownRequest) -> JoinWindowPlan {
    let limit = pushdown.limit();
    let offset = pushdown.offset();
    let order_by = pushdown.order_by();
    if order_by.is_empty() {
        // Exasol rejects OFFSET without ORDER BY and a per-shard offset does not compose.
        if offset != 0 {
            return JoinWindowPlan::BroadcastUnservable;
        }
        return match limit {
            Some(n) => JoinWindowPlan::BareLimit(n),
            None => JoinWindowPlan::Unbounded,
        };
    }

    let mut keys = Vec::with_capacity(order_by.len());
    for element in order_by {
        // The wrapper binds ORDER BY against emitted columns and appends no hidden ones, so
        // only a flagged plain column, never an expression, is servable.
        let Some(key) = parse_sort_key_element(element) else {
            return JoinWindowPlan::BroadcastUnservable;
        };
        keys.push(ParsedSortKey::Column(key));
    }
    JoinWindowPlan::Ordered {
        keys,
        limit,
        offset,
    }
}

#[cfg(test)]
#[path = "planning_tests.rs"]
mod tests;
