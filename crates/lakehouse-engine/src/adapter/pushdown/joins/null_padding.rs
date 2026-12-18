//! The one owner of which join legs an outer join can NULL-pad. A WHERE conjunct over such a leg
//! must still see the padded rows, so nothing prunes or filters that leg before its join.

use vs_expression::Expr;

use super::super::request::{FromClause, JoinKind};
use super::planning::JoinNode;

/// Whether a join of `kind` NULL-pads its (left, right) side.
pub(in crate::adapter::pushdown) fn padded_sides(kind: JoinKind) -> (bool, bool) {
    match kind {
        JoinKind::Inner => (false, false),
        JoinKind::LeftOuter => (false, true),
        JoinKind::RightOuter => (true, false),
        JoinKind::FullOuter => (true, true),
    }
}

/// Whether `node` NULL-pads `leg`.
pub(super) fn pads(node: &JoinNode, leg: usize) -> bool {
    let (left, right) = padded_sides(node.kind);
    (left && node.left.contains(&leg)) || (right && node.right.contains(&leg))
}

/// Per leg, whether some node NULL-pads it. All false for an all-inner join.
pub(super) fn null_padded_legs(nodes: &[JoinNode], leg_count: usize) -> Vec<bool> {
    (0..leg_count)
        .map(|leg| nodes.iter().any(|node| pads(node, leg)))
        .collect()
}

/// Whether some node is an outer join. Its condition then decides which rows are padded, so no
/// condition of the tree moves to another node.
pub(super) fn has_outer_join(nodes: &[JoinNode]) -> bool {
    nodes.iter().any(|node| node.kind != JoinKind::Inner)
}

/// The condition of every inner join outside an outer join's NULL-padded side, whose filters may
/// move to `WHERE`. Inside a padded side, `WHERE` would also drop the outer join's padded rows.
pub(super) fn movable_conditions(node: &mut FromClause) -> Vec<&mut Expr> {
    let mut conditions = Vec::new();
    collect_movable(node, false, &mut conditions);
    conditions
}

fn collect_movable<'a>(node: &'a mut FromClause, padded: bool, out: &mut Vec<&'a mut Expr>) {
    let FromClause::Join {
        kind,
        left,
        right,
        condition,
    } = node
    else {
        return;
    };
    let (left_padded, right_padded) = padded_sides(*kind);
    collect_movable(left, padded || left_padded, out);
    collect_movable(right, padded || right_padded, out);
    if *kind == JoinKind::Inner && !padded {
        out.push(condition);
    }
}

#[cfg(test)]
#[path = "null_padding_tests.rs"]
mod tests;
