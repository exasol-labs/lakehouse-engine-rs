use super::super::super::request::FromClause;
use super::super::attribution::JoinLegs;
use super::super::planning::{DetectedJoin, JoinLeaf, JoinNode};
use super::*;
use crate::adapter::pushdown::test_support::{
    aliased_col, and, ast, compare, num_lit, or, parse_pushdown, predicate_equal, scalar_fn,
    str_lit, table_col, table_ref, table_ref_as,
};
use crate::adapter::table_identity::TableIdentifier;
use serde_json::Value as Json;

fn leaf(table_name: &str, table_alias: Option<&str>) -> JoinLeaf {
    JoinLeaf {
        table_name: table_name.to_string(),
        table_alias: table_alias.map(str::to_string),
        table_identifier: TableIdentifier::iceberg(format!(
            "lh.{}",
            table_name.to_ascii_lowercase()
        )),
    }
}

fn legs(leaves: &[JoinLeaf]) -> JoinLegs {
    DetectedJoin {
        tables: leaves.to_vec(),
        nodes: Vec::new(),
    }
    .legs()
}

/// Legs 0, 1, 2: `A`, `B`, `C`.
fn three_legs() -> JoinLegs {
    legs(&[leaf("A", None), leaf("B", None), leaf("C", None)])
}

/// One table joined to itself as `X` (leg 0) and `Y` (leg 1).
fn self_join() -> JoinLegs {
    legs(&[leaf("T", Some("X")), leaf("T", Some("Y"))])
}

fn plus(left: Json, right: Json) -> Json {
    scalar_fn("ADD", [left, right])
}

fn join(join_type: &str, left: Json, right: Json, condition: Json) -> Json {
    serde_json::json!({
        "type": "join", "join_type": join_type, "left": left, "right": right, "condition": condition
    })
}

fn inner(left: Json, right: Json, condition: Json) -> Json {
    join("inner", left, right, condition)
}

fn request(from: Json, filter: Option<Json>) -> PushdownRequest {
    let mut json = serde_json::json!({
        "type": "select", "from": from, "selectListDataTypes": []
    });
    if let Some(filter) = filter {
        json["filter"] = filter;
    }
    parse_pushdown(&json).expect("a whole-row request")
}

fn ab_key() -> Json {
    predicate_equal(table_col("A", "K"), table_col("B", "K"))
}

fn bc_key() -> Json {
    predicate_equal(table_col("B", "K"), table_col("C", "K"))
}

fn a_filter() -> Json {
    predicate_equal(table_col("A", "R"), str_lit("x"))
}

fn b_filter() -> Json {
    compare("predicate_less", table_col("B", "N"), num_lit(5))
}

fn c_filter() -> Json {
    predicate_equal(table_col("C", "R"), str_lit("y"))
}

/// The equality cases both tests share: (case, legs, conjunct, join equality, join key).
fn equality_cases() -> Vec<(&'static str, JoinLegs, Json, bool, bool)> {
    vec![
        ("bare columns", three_legs(), ab_key(), true, true),
        (
            "bare columns written right to left",
            three_legs(),
            predicate_equal(table_col("B", "K"), table_col("A", "K")),
            true,
            true,
        ),
        (
            "an expression side",
            three_legs(),
            predicate_equal(table_col("A", "K"), plus(table_col("B", "K"), num_lit(1))),
            true,
            true,
        ),
        (
            "a same-leg equality",
            three_legs(),
            predicate_equal(table_col("A", "K"), table_col("A", "J")),
            false,
            false,
        ),
        (
            "a side reading two legs",
            three_legs(),
            predicate_equal(
                plus(table_col("A", "K"), table_col("B", "K")),
                table_col("C", "K"),
            ),
            true,
            false,
        ),
        (
            "sides sharing a leg",
            three_legs(),
            predicate_equal(
                plus(table_col("A", "K"), table_col("B", "K")),
                table_col("A", "J"),
            ),
            false,
            false,
        ),
        (
            "a side reading no column",
            three_legs(),
            predicate_equal(table_col("A", "K"), num_lit(1)),
            false,
            false,
        ),
        (
            "a self-join's two occurrences",
            self_join(),
            predicate_equal(aliased_col("T", "X", "K"), aliased_col("T", "Y", "K")),
            true,
            true,
        ),
        (
            "one occurrence of a self-join",
            self_join(),
            predicate_equal(aliased_col("T", "X", "K"), aliased_col("T", "X", "J")),
            false,
            false,
        ),
        (
            "a comparison across legs",
            three_legs(),
            compare("predicate_less", table_col("A", "K"), table_col("B", "K")),
            false,
            false,
        ),
    ]
}

#[test]
fn a_join_equality_reads_disjoint_non_empty_leg_sets() {
    for (case, legs, conjunct, expected, _) in equality_cases() {
        assert_eq!(is_join_equality(&ast(&conjunct), &legs), expected, "{case}");
    }
}

#[test]
fn a_join_key_reads_one_leg_on_each_side() {
    for (case, legs, conjunct, _, expected) in equality_cases() {
        assert_eq!(
            join_key_legs(&ast(&conjunct), &legs).is_some(),
            expected,
            "{case}"
        );
    }
}

#[test]
fn a_join_key_names_its_two_legs_in_from_tree_order() {
    let legs = three_legs();
    let reversed = predicate_equal(table_col("B", "J"), table_col("A", "J"));
    let across = predicate_equal(table_col("C", "K"), table_col("A", "K"));

    assert_eq!(join_key_legs(&ast(&ab_key()), &legs), Some((0, 1)));
    assert_eq!(join_key_legs(&ast(&reversed), &legs), Some((0, 1)));
    assert_eq!(join_key_legs(&ast(&across), &legs), Some((0, 2)));
    assert_eq!(join_key_legs(&ast(&a_filter()), &legs), None);
}

#[test]
fn filters_of_a_nested_three_leg_tree_move_to_the_top_level_filter() {
    let from = inner(
        inner(table_ref("A"), table_ref("B"), and([ab_key(), a_filter()])),
        table_ref("C"),
        and([bc_key(), c_filter(), b_filter()]),
    );

    let moved = move_condition_filters(&request(from, None), &three_legs())
        .expect("both conditions hold a filter");

    let expected_from = inner(
        inner(table_ref("A"), table_ref("B"), ab_key()),
        table_ref("C"),
        bc_key(),
    );
    assert_eq!(moved.from(), request(expected_from, None).from());
    assert_eq!(
        moved.filter(),
        Some(&ast(&and([a_filter(), c_filter(), b_filter()])))
    );
}

#[test]
fn moved_filters_are_conjoined_after_the_existing_filter() {
    let existing = and([b_filter(), or([a_filter(), c_filter()])]);
    let from = inner(table_ref("A"), table_ref("B"), and([ab_key(), a_filter()]));

    let moved = move_condition_filters(&request(from, Some(existing)), &three_legs())
        .expect("the condition holds a filter");

    assert_eq!(
        moved.filter(),
        Some(&ast(&and([
            b_filter(),
            or([a_filter(), c_filter()]),
            a_filter()
        ])))
    );
}

#[test]
fn several_join_equalities_stay_as_one_conjunction() {
    let second_key = predicate_equal(table_col("A", "J"), table_col("B", "J"));
    let from = inner(
        table_ref("A"),
        table_ref("B"),
        and([ab_key(), a_filter(), second_key.clone()]),
    );

    let moved = move_condition_filters(&request(from, None), &three_legs())
        .expect("the condition holds a filter");

    assert_eq!(*condition(&moved), ast(&and([ab_key(), second_key])));
    assert_eq!(moved.filter(), Some(&ast(&a_filter())));
}

#[test]
fn a_self_join_filter_keeps_its_occurrence_alias() {
    let key = predicate_equal(aliased_col("T", "X", "K"), aliased_col("T", "Y", "K"));
    let filter = predicate_equal(aliased_col("T", "Y", "R"), str_lit("x"));
    let from = inner(
        table_ref_as("T", Some("X")),
        table_ref_as("T", Some("Y")),
        and([key.clone(), filter.clone()]),
    );

    let moved = move_condition_filters(&request(from, None), &self_join())
        .expect("the condition holds a filter");

    assert_eq!(*condition(&moved), ast(&key));
    assert_eq!(moved.filter(), Some(&ast(&filter)));
}

#[test]
fn a_condition_without_a_join_equality_or_a_filter_is_left_whole() {
    let keyless = and([
        compare("predicate_less", table_col("A", "K"), table_col("B", "K")),
        a_filter(),
    ]);
    for (case, condition) in [("no join equality", keyless), ("keys only", ab_key())] {
        let from = inner(table_ref("A"), table_ref("B"), condition);

        let moved = move_condition_filters(&request(from, None), &three_legs());

        assert!(moved.is_none(), "{case}");
    }
}

#[test]
fn a_keyless_join_keeps_its_condition_while_another_join_moves() {
    let keyless = and([
        compare("predicate_less", table_col("B", "K"), table_col("C", "K")),
        c_filter(),
    ]);
    let from = inner(
        inner(table_ref("A"), table_ref("B"), and([ab_key(), a_filter()])),
        table_ref("C"),
        keyless.clone(),
    );

    let moved = move_condition_filters(&request(from, None), &three_legs())
        .expect("the lower condition holds a filter");

    assert_eq!(*condition(&moved), ast(&keyless));
    assert_eq!(moved.filter(), Some(&ast(&a_filter())));
}

/// Scenario: The filters of a join on an outer join's null-supplying side stay in its condition
#[test]
fn outer_joins_and_null_supplying_subtrees_keep_their_conditions() {
    let ab = || inner(table_ref("A"), table_ref("B"), and([ab_key(), a_filter()]));
    let ab_moved = || inner(table_ref("A"), table_ref("B"), ab_key());
    let bc_cond = || and([bc_key(), c_filter()]);
    // (case, from, expected from, expected filter)
    let cases: Vec<(&str, Json, Json, Option<Json>)> = vec![
        (
            "left_outer",
            join(
                "left_outer",
                table_ref("A"),
                table_ref("B"),
                and([ab_key(), a_filter()]),
            ),
            join(
                "left_outer",
                table_ref("A"),
                table_ref("B"),
                and([ab_key(), a_filter()]),
            ),
            None,
        ),
        (
            "right_outer",
            join(
                "right_outer",
                table_ref("A"),
                table_ref("B"),
                and([ab_key(), a_filter()]),
            ),
            join(
                "right_outer",
                table_ref("A"),
                table_ref("B"),
                and([ab_key(), a_filter()]),
            ),
            None,
        ),
        (
            "full_outer",
            join(
                "full_outer",
                table_ref("A"),
                table_ref("B"),
                and([ab_key(), a_filter()]),
            ),
            join(
                "full_outer",
                table_ref("A"),
                table_ref("B"),
                and([ab_key(), a_filter()]),
            ),
            None,
        ),
        (
            "inner on the null-supplying side of a left outer join",
            join("left_outer", table_ref("C"), ab(), bc_key()),
            join("left_outer", table_ref("C"), ab(), bc_key()),
            None,
        ),
        (
            "inner on the null-supplying side of a right outer join",
            join("right_outer", ab(), table_ref("C"), bc_key()),
            join("right_outer", ab(), table_ref("C"), bc_key()),
            None,
        ),
        (
            "inner on the left side of a full outer join",
            join("full_outer", ab(), table_ref("C"), bc_key()),
            join("full_outer", ab(), table_ref("C"), bc_key()),
            None,
        ),
        (
            "inner on the right side of a full outer join",
            join("full_outer", table_ref("C"), ab(), bc_key()),
            join("full_outer", table_ref("C"), ab(), bc_key()),
            None,
        ),
        (
            "inner on the preserved side of a left outer join",
            join("left_outer", ab(), table_ref("C"), bc_key()),
            join("left_outer", ab_moved(), table_ref("C"), bc_key()),
            Some(a_filter()),
        ),
        (
            "inner on the preserved side of a right outer join",
            join("right_outer", table_ref("C"), ab(), bc_key()),
            join("right_outer", table_ref("C"), ab_moved(), bc_key()),
            Some(a_filter()),
        ),
        (
            "inner above a right outer join",
            inner(
                join("right_outer", table_ref("A"), table_ref("B"), ab_key()),
                table_ref("C"),
                bc_cond(),
            ),
            inner(
                join("right_outer", table_ref("A"), table_ref("B"), ab_key()),
                table_ref("C"),
                bc_key(),
            ),
            Some(c_filter()),
        ),
    ];
    for (case, from, expected_from, expected_filter) in cases {
        let original = request(from, None);

        let moved = move_condition_filters(&original, &three_legs());

        let result = moved.as_ref().unwrap_or(&original);
        let expected = request(expected_from, expected_filter);
        assert_eq!(result.from(), expected.from(), "{case}");
        assert_eq!(result.filter(), expected.filter(), "{case}");
    }
}

/// The condition of `pushdown`'s top-level join.
fn condition(pushdown: &PushdownRequest) -> &Expr {
    match pushdown.from() {
        Some(FromClause::Join { condition, .. }) => condition,
        other => panic!("not a join: {other:?}"),
    }
}

/// `A <join> B ON a.k = b.k AND b.r = 'x' AND a.r = 'y' AND a.v < b.v`: only the conjunct that
/// reads the right leg alone filters it, and only under a left outer join, whose unmatched right
/// rows the join drops.
#[test]
fn only_a_left_outer_join_filters_its_right_leg_by_the_conjuncts_that_read_it_alone() {
    let right_only = predicate_equal(table_col("B", "R"), str_lit("x"));
    let condition = ast(&and([
        predicate_equal(table_col("A", "K"), table_col("B", "K")),
        right_only.clone(),
        predicate_equal(table_col("A", "R"), str_lit("y")),
        compare("predicate_less", table_col("A", "V"), table_col("B", "V")),
    ]));
    let legs = three_legs();
    let joined = |kind, right: std::ops::Range<usize>| {
        [JoinNode {
            kind,
            condition: condition.clone(),
            left: 0..1,
            right,
        }]
    };

    let left_outer = joined(JoinKind::LeftOuter, 1..2);
    assert_eq!(
        null_supplying_leg_filter(&left_outer, &legs, 1),
        Some(ast(&right_only))
    );
    assert_eq!(null_supplying_leg_filter(&left_outer, &legs, 0), None);
    for kind in [JoinKind::Inner, JoinKind::RightOuter, JoinKind::FullOuter] {
        assert_eq!(
            null_supplying_leg_filter(&joined(kind, 1..2), &legs, 1),
            None,
            "{kind:?}"
        );
    }
    // The right side is a join of B and C: filtering B there is not the join's own filter.
    assert_eq!(
        null_supplying_leg_filter(&joined(JoinKind::LeftOuter, 1..3), &legs, 1),
        None
    );
}
