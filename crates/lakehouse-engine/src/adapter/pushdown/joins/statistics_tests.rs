use super::super::super::request::JoinKind;
use super::super::planning::{DetectedJoin, JoinLeaf, JoinNode};
use super::*;
use crate::adapter::pushdown::test_support::{
    aliased_col, and, ast, compare, num_lit, predicate_equal, scalar_fn, str_lit, table_col,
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

/// `leaves` joined left-deep: node `i` joins legs `0..=i` with leg `i + 1` on `conditions[i]`.
fn left_deep(leaves: &[JoinLeaf], conditions: &[(JoinKind, Json)]) -> DetectedJoin {
    DetectedJoin {
        tables: leaves.to_vec(),
        nodes: conditions
            .iter()
            .enumerate()
            .map(|(node, (kind, condition))| JoinNode {
                kind: *kind,
                condition: ast(condition),
                left: 0..node + 1,
                right: node + 1..node + 2,
            })
            .collect(),
    }
}

fn names(columns: &[&str]) -> BTreeSet<String> {
    columns.iter().map(ToString::to_string).collect()
}

/// Scenario: A join request collects the counts of each leg's join and filter columns
#[test]
fn each_leg_asks_for_the_columns_its_join_conditions_and_filters_read() {
    let join = left_deep(
        &[
            leaf("A", None),
            leaf("B", None),
            leaf("C", None),
            leaf("D", None),
        ],
        &[
            (
                JoinKind::Inner,
                and([
                    predicate_equal(table_col("A", "K"), table_col("B", "K")),
                    predicate_equal(table_col("A", "R"), str_lit("x")),
                ]),
            ),
            (
                JoinKind::LeftOuter,
                predicate_equal(table_col("B", "J"), table_col("C", "J")),
            ),
            // D joins on a condition that reads none of its columns.
            (
                JoinKind::Inner,
                predicate_equal(table_col("A", "K"), num_lit(1)),
            ),
        ],
    );
    let filter = ast(&and([
        compare("predicate_less", table_col("B", "N"), num_lit(5)),
        compare(
            "predicate_greater",
            scalar_fn("ADD", [table_col("A", "K"), table_col("C", "Z")]),
            num_lit(1),
        ),
    ]));

    assert_eq!(
        statistics_columns(&join, Some(&filter)),
        [
            names(&["K", "R"]),
            names(&["J", "K", "N"]),
            names(&["J", "Z"]),
            names(&[])
        ]
    );
}

/// Scenario: A join request collects the counts of each leg's join and filter columns
#[test]
fn each_self_join_occurrence_asks_for_its_own_columns() {
    let join = left_deep(
        &[leaf("T", Some("X")), leaf("T", Some("Y"))],
        &[(
            JoinKind::Inner,
            predicate_equal(aliased_col("T", "X", "K"), aliased_col("T", "Y", "K")),
        )],
    );
    let filter = ast(&compare(
        "predicate_less",
        aliased_col("T", "Y", "N"),
        num_lit(5),
    ));

    assert_eq!(
        statistics_columns(&join, Some(&filter)),
        [names(&["K"]), names(&["K", "N"])]
    );
}

#[test]
fn a_leg_line_names_its_alias_table_and_each_column_count() {
    let join = left_deep(&[leaf("STATS_FACT", None), leaf("STATS_DIM", None)], &[]);

    assert_eq!(
        statistics_line(&join, 0, &names(&["K"]), &[Some(1000)]),
        "LHJOINSTATS relation=LHS_T0 table=STATS_FACT K=1000"
    );
    assert_eq!(
        statistics_line(&join, 1, &names(&["K", "NAME"]), &[Some(10), None]),
        "LHJOINSTATS relation=LHS_T1 table=STATS_DIM K=10 NAME=unknown"
    );
}
