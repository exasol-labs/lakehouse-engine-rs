use super::super::super::support::ColumnTypes;
use super::super::super::test_support::*;
use super::super::plan::{JoinPlan, LegGroup};
use super::super::rendering::place_conditions;
use super::*;
use crate::types::exasol_type::ExasolType;
use serde_json::Value as Json;

#[test]
fn a_split_keeps_each_declined_conjunct_as_exasol_sent_it() {
    // `SECOND(ts, 3)` is a DataFusion arity decline Exasol renders; `LENGTH(amount) > 5`
    // is rewritten, so the equality assertion distinguishes original from rewritten.
    let id_above_five = compare("predicate_greater", col("id"), num_lit(5));
    let second = declined_second_predicate(col("ts"));
    let length = compare(
        "predicate_greater",
        scalar_fn("LENGTH", [col("amount")]),
        num_lit(5),
    );
    let filter = and([id_above_five.clone(), second.clone(), length.clone()]);
    let col_types = column_types(&[
        ("ID", ExasolType::decimal(20, 0)),
        ("TS", ExasolType::BARE_TIMESTAMP),
        ("AMOUNT", ExasolType::decimal(18, 2)),
    ]);
    let placement =
        WherePlacement::single_scan(scan_over(&col_types), &filter_only_request(&filter), None)
            .expect("no row filter declines");

    assert_eq!(
        placement.scan_filter(0),
        Some(
            scan_over(&col_types)
                .filter(&ast(&id_above_five))
                .expect("the bare id comparison renders")
        ),
    );
    assert_eq!(
        placement.wrapper(),
        Some(&ast(&and([second, length]))),
        "the declined half must hold the declined conjuncts as Exasol sent them, not their scan \
         rewrites"
    );
}

/// The single-scan placement of `filter` under the row filter `row_filter`, over ID and REGION.
fn single_scan_under(filter: Option<&Json>, row_filter: &Json) -> Result<WherePlacement, UdfError> {
    let pushdown = match filter {
        Some(filter) => filter_only_request(filter),
        None => parse_pushdown(&serde_json::json!({"selectListDataTypes": []})).unwrap(),
    };
    WherePlacement::single_scan(
        scan_over(&region_columns()),
        &pushdown,
        Some(&ast(row_filter)),
    )
}

fn region_columns() -> ColumnTypes {
    column_types(&[
        ("ID", ExasolType::decimal(20, 0)),
        ("REGION", ExasolType::WIDEST_VARCHAR),
    ])
}

fn rendered(tree: &Json) -> String {
    scan_over(&region_columns())
        .filter(&ast(tree))
        .expect("the tree renders")
}

#[test]
fn a_row_filter_joins_the_scan_filter_and_never_reaches_the_wrapper() {
    let region = compare("predicate_equal", col("REGION"), str_lit("EU"));
    let id = compare("predicate_greater", col("ID"), num_lit(5));
    let second = declined_second_predicate(col("REGION"));
    let both = |sqls: &[String]| vs_expression::conjoin_scan_filters(sqls.to_vec());

    for (case, filter, scan, wrapper) in [
        ("no WHERE", None, Some(rendered(&region)), None),
        (
            "a WHERE that renders whole",
            Some(id.clone()),
            both(&[rendered(&id), rendered(&region)]),
            None,
        ),
        (
            "a WHERE with a declined conjunct",
            Some(and([id.clone(), second.clone()])),
            both(&[rendered(&id), rendered(&region)]),
            Some(ast(&second)),
        ),
        (
            "a WHERE the scan declines whole",
            Some(second.clone()),
            Some(rendered(&region)),
            Some(ast(&second)),
        ),
    ] {
        let placement = single_scan_under(filter.as_ref(), &region).unwrap();

        assert_eq!(placement.scan_filter(0), scan, "{case}");
        assert_eq!(placement.wrapper(), wrapper.as_ref(), "{case}");
    }
}

#[test]
fn a_row_filter_the_scan_declines_refuses_the_query() {
    let error = single_scan_under(None, &declined_second_predicate(col("REGION"))).unwrap_err();

    assert!(
        error.to_string().contains("row filter"),
        "the refusal names the row filter: {error}"
    );
}

/// CUSTOMER (leg 0) joined to ORDERS (leg 1) by a join of `join_type` under `filter`, placed by
/// `plan` with a row filter on each leg.
fn joined_under_row_filters(
    join_type: &str,
    filter: Option<Json>,
    plan: &JoinPlan,
) -> Result<WherePlacement, UdfError> {
    use super::super::tests::{customer_orders_request, equi_condition};
    let mut join = customer_orders_request(
        serde_json::json!({"join_type": join_type}),
        equi_condition(),
    )
    .column(table_col("CUSTOMER", "C_NAME"));
    if let Some(filter) = filter {
        join = join.field("filter", filter);
    }
    let fixture = parsed(&super::super::tests::built_join(join));
    let join = fixture.join();
    let legs = join.legs();
    let sides = fixture.fileless_sides();
    let row_filters = [customer_row(), orders_row()].map(|row| Some(ast(&row)));
    let conditions = place_conditions(
        fixture.request().pushdown().filter(),
        &join.nodes,
        &legs,
        plan,
        &row_filters,
    );
    WherePlacement::of_plan(&conditions, plan, &legs, &sides, &test_context())
}

fn customer_row() -> Json {
    string_equal("CUSTOMER", "C_NAME", "ACME")
}

fn orders_row() -> Json {
    compare(
        "predicate_greater",
        table_col("ORDERS", "O_CUSTKEY"),
        num_lit(5),
    )
}

/// `row`, rendered bare against `table`'s declared columns, as a plain fan-out renders it.
fn rendered_bare(row: &Json, columns: &[(&str, ExasolType)]) -> String {
    scan_over(&column_types(columns))
        .filter(&ast(row).strip_table_alias())
        .expect("the row filter renders")
}

#[test]
fn every_fan_out_applies_its_row_filters_and_the_wrapper_none() {
    let customer = [
        ("C_CUSTKEY", ExasolType::decimal(20, 0)),
        ("C_NAME", ExasolType::varchar(100)),
    ];
    let orders = [
        ("O_CUSTKEY", ExasolType::decimal(20, 0)),
        ("O_ORDERDATE", ExasolType::Date),
    ];
    let declined = declined_second_predicate(table_col("ORDERS", "O_ORDERDATE"));

    for (case, join_type, filter) in [
        ("inner", "inner", None),
        (
            "inner, a declined conjunct",
            "inner",
            Some(declined.clone()),
        ),
        ("left outer, the padded leg plain", "left_outer", None),
    ] {
        let placement =
            joined_under_row_filters(join_type, filter.clone(), &JoinPlan::n_scan(2)).unwrap();

        assert_eq!(
            placement.scan_filter(0),
            Some(rendered_bare(&customer_row(), &customer)),
            "{case}"
        );
        assert_eq!(
            placement.scan_filter(1),
            Some(rendered_bare(&orders_row(), &orders)),
            "{case}"
        );
        assert_eq!(
            placement.wrapper(),
            filter.map(|f| ast(&f)).as_ref(),
            "{case}"
        );
    }

    let pair = joined_under_row_filters(
        "left_outer",
        None,
        &JoinPlan::broadcasting(2, &LegGroup::left_outer_pair(0, 1)),
    )
    .unwrap();
    let pair_filter = pair.scan_filter(0).expect("the preserved leg's row filter");
    assert!(pair_filter.contains("ACME"), "{pair_filter}");
    assert!(
        !pair_filter.contains("O_CUSTKEY"),
        "the padded leg's row filter runs in the pair's condition, not after its join: {pair_filter}"
    );
    assert_eq!(pair.wrapper(), None);
}
