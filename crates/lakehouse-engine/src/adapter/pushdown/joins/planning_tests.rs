use super::super::tests::{
    equi_condition, join_request, nq3_join_request, resolved_side, self_join_request,
    three_table_join_request,
};
use super::*;
use crate::adapter::pushdown::test_support::*;
use serde_json::Value as Json;

#[test]
fn genuine_inner_equi_join_is_detected_with_both_idents() {
    let join = detected_join(&join_request(Json::Null, equi_condition()));

    assert_eq!(
        leg_identifiers(&join),
        [("CUSTOMER", "lh.customer"), ("ORDERS", "lh.orders")]
    );
    assert_eq!(
        join.conditions().cloned().collect::<Vec<_>>(),
        vec![ast(&equi_condition())]
    );
}

#[test]
fn plain_single_table_request_is_not_a_join() {
    assert_eq!(join_shape(&nq4_request()), JoinShape::NotAJoin);
}

/// `ON c = o AND c < o` arrives as one `predicate_and` condition, and detection keeps it whole:
/// moving `c < o` to WHERE is `plan_join`'s step, not detection's.
#[test]
fn a_non_equi_conjunct_stays_in_the_one_join_condition() {
    let condition = and([
        equi_condition(),
        compare(
            "predicate_less",
            table_col("CUSTOMER", "C_CUSTKEY"),
            table_col("ORDERS", "O_CUSTKEY"),
        ),
    ]);
    let join = detected_join(&join_request(Json::Null, condition.clone()));

    assert_eq!(join.tables.len(), 2);
    assert_eq!(
        join.conditions().cloned().collect::<Vec<_>>(),
        vec![ast(&condition)]
    );
}

#[test]
fn three_table_inner_join_is_unified_join() {
    let join = detected_join(&three_table_join_request());

    assert_eq!(
        leg_identifiers(&join),
        [
            ("CUSTOMER", "lh.customer"),
            ("ORDERS", "lh.orders"),
            ("LINEITEM", "lh.lineitem")
        ]
    );
    assert_eq!(join.nodes.len(), 2, "N-1 conditions for N=3 tables");
}

#[test]
fn each_join_node_keeps_its_kind_condition_and_side_legs() {
    let join = detected_join(&join_request(
        serde_json::json!({"join_type": "left_outer"}),
        equi_condition(),
    ));

    assert_eq!(
        join.nodes,
        [JoinNode {
            kind: JoinKind::LeftOuter,
            condition: ast(&equi_condition()),
            left: 0..1,
            right: 1..2,
        }]
    );
    let three = detected_join(&three_table_join_request());
    let sides: Vec<_> = three
        .nodes
        .iter()
        .map(|n| (n.left.clone(), n.right.clone()))
        .collect();
    assert_eq!(sides, [(0..1, 1..2), (0..2, 2..3)], "post-order");
}

/// Scenario: Each join leg resolves its catalog identifier from its own identifier note
#[test]
fn each_leg_reads_its_identifier_from_its_own_involved_table() {
    let mut request = three_table_join_request();
    request["involvedTables"].as_array_mut().unwrap().reverse();
    let request = with_identifier_notes(
        request,
        &[
            ("CUSTOMER", "a.customer"),
            ("ORDERS", "b.orders"),
            ("LINEITEM", "c.lineitem"),
        ],
    );

    assert_eq!(
        leg_identifiers(&detected_join(&request)),
        [
            ("CUSTOMER", "a.customer"),
            ("ORDERS", "b.orders"),
            ("LINEITEM", "c.lineitem")
        ]
    );
}

/// Scenario: Each join leg resolves its catalog identifier from its own identifier note
#[test]
fn a_leg_without_an_identifier_note_is_err() {
    let mut request = three_table_join_request();
    request["involvedTables"][2]
        .as_object_mut()
        .unwrap()
        .remove("adapterNotes");
    let err = detect_join(
        &adapter_request(&request),
        &parse_pushdown(&request["pushdownRequest"]).expect("the request parses"),
    )
    .expect_err("LINEITEM has no note: must be Err, not a decline");
    let message = err.to_string();
    assert!(
        message.contains("LINEITEM") && message.contains("ALTER VIRTUAL SCHEMA ... REFRESH"),
        "error must name the table and the refresh: {message}"
    );
}

#[test]
fn four_table_inner_join_is_unified_join() {
    let join = detected_join(&nq3_join_request());

    assert_eq!(
        leg_identifiers(&join),
        [
            ("PART", "lh.part"),
            ("PARTSUPP", "lh.partsupp"),
            ("SUPPLIER", "lh.supplier"),
            ("NATION", "lh.nation")
        ]
    );
    assert_eq!(join.nodes.len(), 3, "N-1 conditions for N=4 tables");
}

/// Each leg's table name and catalog identifier, in leg order.
fn leg_identifiers(join: &DetectedJoin) -> Vec<(&str, &str)> {
    join.tables
        .iter()
        .map(|leaf| {
            (
                leaf.table_name.as_str(),
                leaf.table_identifier.name.as_str(),
            )
        })
        .collect()
}

fn leaf_keys(join: &DetectedJoin) -> Vec<(&str, Option<&str>)> {
    join.tables
        .iter()
        .map(|leaf| (leaf.table_name.as_str(), leaf.table_alias.as_deref()))
        .collect()
}

#[test]
fn two_leg_self_join_leaves_carry_their_own_aliases() {
    let request = self_join_request(&[Some("A"), Some("B")]);
    let join = detected_join(&request);

    assert_eq!(
        leaf_keys(&join),
        [("FACT_ORDERS", Some("A")), ("FACT_ORDERS", Some("B"))]
    );
    assert_eq!(
        join.tables[0].table_identifier, join.tables[1].table_identifier,
        "both occurrences resolve to the same catalog table"
    );
}

#[test]
fn unaliased_self_join_leg_collects_none_and_stays_distinct() {
    let request = self_join_request(&[None, Some("B")]);
    let join = detected_join(&request);

    let keys = leaf_keys(&join);
    assert_eq!(keys, [("FACT_ORDERS", None), ("FACT_ORDERS", Some("B"))]);
    assert_ne!(keys[0], keys[1], "the two legs must remain distinguishable");
}

#[test]
fn mixed_case_leaf_alias_is_retained_verbatim() {
    let request = self_join_request(&[Some("myAlias"), Some("B")]);
    let join = detected_join(&request);

    assert_eq!(join.tables[0].table_alias.as_deref(), Some("myAlias"));
}

#[test]
fn three_leg_left_deep_self_join_collects_one_aliased_leaf_per_occurrence() {
    let request = self_join_request(&[Some("A"), Some("B"), Some("C")]);
    let join = detected_join(&request);

    assert_eq!(
        leaf_keys(&join),
        [
            ("FACT_ORDERS", Some("A")),
            ("FACT_ORDERS", Some("B")),
            ("FACT_ORDERS", Some("C")),
        ]
    );
    assert_eq!(join.nodes.len(), 2, "N-1 conditions for N=3 legs");
}

#[test]
fn unaliased_two_table_join_leaves_carry_no_alias() {
    let request = join_request(Json::Null, equi_condition());
    let join = detected_join(&request);

    assert_eq!(leaf_keys(&join), [("CUSTOMER", None), ("ORDERS", None)]);
}

#[test]
fn resolved_side_sums_file_bytes_saturating() {
    assert_eq!(
        resolved_side("ORDERS", vec![("a", 100), ("b", 250), ("c", 4)]).total_bytes,
        354
    );
    assert_eq!(resolved_side("EMPTY", vec![]).total_bytes, 0);
    assert_eq!(
        resolved_side("HUGE", vec![("x", u64::MAX), ("y", 1)]).total_bytes,
        u64::MAX
    );
}
