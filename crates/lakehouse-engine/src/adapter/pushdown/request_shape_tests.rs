use super::super::test_support::*;
use super::*;
use crate::types::exasol_type::ExasolType;
use serde_json::Value as Json;

const T_COLUMNS: [(&str, ExasolType); 4] = [
    ("REGION", ExasolType::WIDEST_VARCHAR),
    ("AMOUNT", ExasolType::decimal(18, 2)),
    ("NAME", ExasolType::WIDEST_VARCHAR),
    ("ID", ExasolType::decimal(20, 0)),
];

#[test]
fn grouped_numeric_aggregate_classifies_as_grouped() {
    let (req, scan) = pushdown_request("T", &T_COLUMNS)
        .group_by(vec![col("REGION")])
        .column(col("REGION"))
        .item(
            agg_item("SUM", Some("AMOUNT"), false),
            ExasolType::decimal(36, 2),
        )
        .build_scanned();
    let shape = classify_request_shape(&req, scan);
    assert!(
        matches!(shape, RequestShape::Grouped { having: None, .. }),
        "numeric grouped aggregate must decompose: {shape:?}"
    );
}

#[test]
fn a_grouped_request_the_partials_cannot_answer_falls_through_to_the_wrapper() {
    let sum = |column| agg_item("SUM", Some(column), false);
    let greater = |left, right| compare("predicate_greater", left, num_lit(right));
    // (case, HAVING, the aggregate item beside REGION; `None` selects COUNT(*))
    let cases = [
        (
            "a non-numeric aggregate with no HAVING",
            None,
            Some(sum("NAME")),
        ),
        (
            "a non-numeric aggregate with a HAVING",
            Some(greater(sum("NAME"), 1)),
            Some(sum("NAME")),
        ),
        (
            "a HAVING aggregate the select list does not compute",
            Some(greater(sum("AMOUNT"), 10)),
            None,
        ),
        (
            "an AND junction that matches only partly, as a whole",
            Some(and([greater(count_star(), 0), greater(sum("AMOUNT"), 10)])),
            None,
        ),
        (
            "a DISTINCT aggregate in the HAVING",
            Some(greater(agg_item("COUNT", Some("ID"), true), 1)),
            None,
        ),
    ];
    for (case, having, aggregate) in cases {
        let mut request = pushdown_request("T", &T_COLUMNS).group_by(vec![col("REGION")]);
        if let Some(having) = having {
            request = request.field("having", having);
        }
        let request = request.column(col("REGION"));
        let (req, scan) = match aggregate {
            Some(item) => request.item(item, ExasolType::WIDEST_VARCHAR),
            None => request.count_star(),
        }
        .build_scanned();
        let shape = classify_request_shape(&req, scan);
        assert!(
            matches!(shape, RequestShape::GroupByWrapper),
            "{case} must route to the wrapper, not Grouped or Err: {shape:?}"
        );
    }
}

#[test]
fn grouped_having_fully_matched_stays_grouped() {
    let (req, scan) = pushdown_request("T", &T_COLUMNS)
        .group_by(vec![col("REGION")])
        .field(
            "having",
            compare(
                "predicate_greater",
                agg_item("SUM", Some("AMOUNT"), false),
                num_lit(10),
            ),
        )
        .column(col("REGION"))
        .item(
            agg_item("SUM", Some("AMOUNT"), false),
            ExasolType::WIDEST_VARCHAR,
        )
        .build_scanned();
    let shape = classify_request_shape(&req, scan);
    match shape {
        RequestShape::Grouped {
            having: Some(sql), ..
        } => {
            assert!(
                sql.contains("PARTIAL_sum_0"),
                "rendered HAVING must reference the merged partial: {sql}"
            );
            assert!(
                !sql.contains("AMOUNT"),
                "rendered HAVING must NOT reference the source column AMOUNT: {sql}"
            );
        }
        other => panic!("expected Grouped {{ having: Some(sql), .. }}, got {other:?}"),
    }
}

#[test]
fn grouped_order_by_aggregate_absent_from_select_list_classifies_grouped() {
    let sorted_by_unselected_sum = || {
        pushdown_request("T", &T_COLUMNS)
            .group_by(vec![col("REGION")])
            .order_by(serde_json::json!([order_by_element(
                agg_item("SUM", Some("AMOUNT"), false),
                false,
                true
            )]))
            .column(col("REGION"))
    };
    for (label, builder) in [
        (
            "group-key-only select list",
            sorted_by_unselected_sum().limit(5),
        ),
        (
            "different select-list aggregate",
            sorted_by_unselected_sum().count_star(),
        ),
    ] {
        let (req, scan) = builder.build_scanned();
        match classify_request_shape(&req, scan) {
            RequestShape::Grouped {
                order_by: Some(order_by),
                ..
            } => assert!(
                order_by.starts_with(r#"CAST(SUM("PARTIAL_sum_"#),
                "{label}: the merge must sort on the hidden partial: {order_by}"
            ),
            other => panic!("{label}: expected Grouped with a merge ORDER BY, got {other:?}"),
        }
    }
}

#[test]
fn grouped_order_by_group_key_classifies_grouped_with_resolved_clause() {
    let (req, scan) = pushdown_request("T", &T_COLUMNS)
        .group_by(vec![col("REGION")])
        .order_by(serde_json::json!([order_by_element(
            col("REGION"),
            true,
            true
        )]))
        .column(col("REGION"))
        .item(
            agg_item("SUM", Some("AMOUNT"), false),
            ExasolType::WIDEST_VARCHAR,
        )
        .build_scanned();
    match classify_request_shape(&req, scan) {
        RequestShape::Grouped { order_by, .. } => assert_eq!(
            order_by.as_deref(),
            Some(r#""GK_0" ASC NULLS LAST"#),
            "the classifier must carry the resolved merge ORDER BY"
        ),
        other => panic!("expected Grouped, got {other:?}"),
    }
}

#[test]
fn single_group_numeric_aggregate_classifies_as_single_group() {
    let (req, scan) = pushdown_request("T", &T_COLUMNS)
        .item(
            agg_item("SUM", Some("AMOUNT"), false),
            ExasolType::WIDEST_VARCHAR,
        )
        .build_scanned();
    let shape = classify_request_shape(&req, scan);
    match shape {
        RequestShape::SingleGroupAgg {
            items,
            having: None,
            ..
        } => assert_eq!(items.len(), 1),
        other => panic!("expected SingleGroupAgg, got {other:?}"),
    }
}

#[test]
fn single_group_count_distinct_classifies_as_single_group() {
    let (req, scan) = pushdown_request("T", &T_COLUMNS)
        .item(
            agg_item("COUNT", Some("ID"), true),
            ExasolType::WIDEST_VARCHAR,
        )
        .build_scanned();
    let shape = classify_request_shape(&req, scan);
    assert!(
        matches!(shape, RequestShape::SingleGroupAgg { .. }),
        "a single-group COUNT(DISTINCT) is a single-group shape: {shape:?}"
    );
}

#[test]
fn plain_projection_classifies_as_row_scan() {
    let (req, scan) = pushdown_request("T", &T_COLUMNS)
        .column(col("REGION"))
        .column(col("AMOUNT"))
        .build_scanned();
    let shape = classify_request_shape(&req, scan);
    assert!(
        matches!(shape, RequestShape::RowScan),
        "a plain projection is a row scan: {shape:?}"
    );
}

/// Every item declared `VARCHAR(2000000)`: the classification reads no item type.
fn single_group(
    select_list: Json,
    having: Option<Json>,
) -> (PushdownRequest, ScanTranslator<'static>) {
    let items = select_list.as_array().expect("a select-list array").clone();
    let request = items
        .into_iter()
        .fold(pushdown_request("T", &T_COLUMNS), |request, item| {
            request.item(item, ExasolType::WIDEST_VARCHAR)
        })
        .single_group();
    let request = match having {
        Some(having) => request.field("having", having),
        None => request,
    };
    request.build_scanned()
}

fn count_greater_than(n: i64) -> Json {
    compare("predicate_greater", count_star(), num_lit(n))
}

#[test]
fn single_group_having_over_a_split_aggregate_renders_over_the_merge() {
    let (req, scan) = single_group(
        serde_json::json!([count_star()]),
        Some(count_greater_than(100)),
    );
    match classify_request_shape(&req, scan) {
        RequestShape::SingleGroupAgg {
            having: Some(having),
            ..
        } => assert!(having.contains("> 100"), "{having}"),
        other => panic!("expected SingleGroupAgg with HAVING, got {other:?}"),
    }
}

#[test]
fn single_group_that_does_not_split_never_classifies_as_row_scan() {
    for (req, scan) in [
        single_group(
            serde_json::json!([agg_item("SUM", Some("NAME"), false)]),
            None,
        ),
        single_group(
            serde_json::json!([str_lit("X")]),
            Some(count_greater_than(0)),
        ),
        single_group(
            serde_json::json!([count_star()]),
            Some(compare(
                "predicate_greater",
                agg_item("MAX", Some("AMOUNT"), false),
                num_lit(0),
            )),
        ),
        single_group(
            serde_json::json!([agg_item("COUNT", Some("ID"), true)]),
            Some(predicate_equal(num_lit(1), num_lit(1))),
        ),
    ] {
        let shape = classify_request_shape(&req, scan);
        assert!(
            matches!(shape, RequestShape::SingleGroupWrapper),
            "{req:?}: {shape:?}"
        );
    }
}
