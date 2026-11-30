use super::super::planning::JoinNode;
use super::*;
use vs_expression::Expr;

fn node(kind: JoinKind, left: std::ops::Range<usize>, right: std::ops::Range<usize>) -> JoinNode {
    JoinNode {
        kind,
        condition: Expr::And(Vec::new()),
        left,
        right,
    }
}

#[test]
fn a_join_pads_only_its_null_supplying_sides() {
    let cases = [
        (JoinKind::Inner, [false, false]),
        (JoinKind::LeftOuter, [false, true]),
        (JoinKind::RightOuter, [true, false]),
        (JoinKind::FullOuter, [true, true]),
    ];
    for (kind, padded) in cases {
        assert_eq!(
            null_padded_legs(&[node(kind, 0..1, 1..2)], 2),
            padded,
            "{kind:?}"
        );
    }
}

/// `A LEFT JOIN (B JOIN C)`: the inner join of B and C lies in the padded side, so both pad.
#[test]
fn every_leg_of_a_padded_side_pads_though_its_own_join_is_inner() {
    let nodes = [
        node(JoinKind::Inner, 1..2, 2..3),
        node(JoinKind::LeftOuter, 0..1, 1..3),
    ];

    assert_eq!(null_padded_legs(&nodes, 3), [false, true, true]);
}
