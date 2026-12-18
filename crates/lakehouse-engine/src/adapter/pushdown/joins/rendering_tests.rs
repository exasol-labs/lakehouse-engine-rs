use super::super::plan::{JoinPlan, LegGroup};
use super::super::planning::DetectedJoin;
use super::super::sql_builders::{build_pair_fan_out_sql, build_side_fan_out_sql};
use super::super::tests::{
    broadcast_projection, customer_orders_legs, customer_orders_legs_joined, customer_orders_sides,
    equi_condition, inner_chain, join_request, left_deep, legs_of, orders_lineitem_condition,
    rendered_pair, self_join_legs, three_table_join_request, two_scan_tuning,
};
use super::*;
use crate::adapter::pushdown::request::JoinKind;
use crate::adapter::pushdown::support::RowProjection;
use crate::adapter::pushdown::test_support::*;
use crate::adapter::pushdown::{ProjectedColumn, PushdownContext};
use crate::scan::spec::ColumnRef;
use crate::types::exasol_type::ExasolType;
use serde_json::Value as Json;

#[test]
fn join_condition_renders_via_translator() {
    let request = join_request(Json::Null, equi_condition());
    let fixture = parsed(&request);
    let sides = fixture.fileless_sides();
    let both_legs: Vec<(String, ExasolType)> = sides
        .iter()
        .flat_map(|side| side.column_types.iter())
        .map(|(column, column_type)| (column.name.clone(), column_type.exa_type))
        .collect();
    let both_legs = column_types(&both_legs);
    assert_eq!(
        scan_over(&both_legs)
            .expression(&ast(&equi_condition()))
            .map(|fragment| fragment.sql)
            .as_deref(),
        Some(r#"("C_CUSTKEY" = "O_CUSTKEY")"#),
        "the equi-condition must render to a bare-name DataFusion boolean expr"
    );

    let rendered = rendered_pair(&request).expect("an equi-join must render, not decline");
    assert_eq!(
        rendered.condition, r#"("LHS_T0"."C_CUSTKEY" = "LHS_T1"."O_CUSTKEY")"#,
        "each operand is qualified by its own leg's alias"
    );
}

#[test]
fn join_where_filter_spanning_both_sides_renders() {
    let mut request = join_request(Json::Null, equi_condition());
    request["pushdownRequest"]["filter"] = and([
        string_equal("CUSTOMER", "C_NAME", "ACME"),
        compare(
            "predicate_greater",
            table_col("ORDERS", "O_ORDERDATE"),
            date_lit("1995-01-01"),
        ),
    ]);

    let rendered = rendered_pair(&request).expect("must render");
    let filter = rendered
        .filter
        .expect("a cross-side WHERE filter must render");
    assert!(
        filter.contains(r#""LHS_T0"."C_NAME""#),
        "the left-side column must appear qualified by its leg in the rendered filter: {filter}"
    );
    assert!(
        filter.contains(r#""LHS_T1"."O_ORDERDATE""#),
        "the right-side column must appear qualified by its leg in the rendered filter: {filter}"
    );
    assert!(
        filter.contains("AND"),
        "the conjunction of both sides must render: {filter}"
    );
}

#[test]
fn join_projection_emits_attribute_each_side_owning_type() {
    let request = join_request(Json::Null, equi_condition());
    let projection = broadcast_projection(&request);
    let (projection, types) = direct_columns(&projection);

    assert_eq!(
        projection,
        vec![
            ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "C_NAME")),
            ProjectionItem::Column(ColumnRef::qualified("LHS_T1", "O_ORDERDATE")),
        ],
        "projection spans both tables in select-list order, each column qualified by its leg"
    );
    assert_eq!(
        types,
        vec![ExasolType::varchar(100), ExasolType::Date],
        "each column's EMITS type comes from the side that owns it"
    );
}

/// Tables `A` and `B` joined on `K`, both carrying a column `X` of a different type.
fn shared_name_join() -> PushdownRequestBuilder {
    pushdown_request(
        "A",
        &[
            ("K", ExasolType::decimal(18, 0)),
            ("X", ExasolType::decimal(18, 0)),
        ],
    )
    .table(
        "B",
        &[
            ("K", ExasolType::decimal(18, 0)),
            ("X", ExasolType::varchar(10)),
        ],
    )
    .field(
        "from",
        inner_join(
            table_ref("A"),
            table_ref("B"),
            predicate_equal(table_col("A", "K"), table_col("B", "K")),
        ),
    )
}

#[test]
fn a_shared_column_name_projects_with_each_leg_relation_and_type() {
    let selecting = shared_name_join()
        .column(table_col("B", "X"))
        .column(table_col("A", "X"))
        .build()
        .0;
    let projection = broadcast_projection(&selecting);
    let (items, types) = direct_columns(&projection);
    let wrapped = projection == RowProjection::Wrapped;
    assert!(!wrapped);
    assert_eq!(
        items,
        vec![
            ProjectionItem::Column(ColumnRef::qualified("LHS_T1", "X")),
            ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "X")),
        ]
    );
    assert_eq!(
        types,
        vec![ExasolType::varchar(10), ExasolType::decimal(18, 0)]
    );

    let projection = broadcast_projection(&shared_name_join().build().0);
    let (full_row, full_types) = direct_columns(&projection);
    assert_eq!(
        full_row,
        vec![
            ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "K")),
            ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "X")),
            ProjectionItem::Column(ColumnRef::qualified("LHS_T1", "K")),
            ProjectionItem::Column(ColumnRef::qualified("LHS_T1", "X")),
        ],
        "the full row lists each leg's columns in leg order"
    );
    assert_eq!(
        full_types,
        vec![
            ExasolType::decimal(18, 0),
            ExasolType::decimal(18, 0),
            ExasolType::decimal(18, 0),
            ExasolType::varchar(10),
        ]
    );
}

#[test]
fn join_projection_resolves_cast_node_to_expr_not_full_row_fallback() {
    let mut request = join_request(Json::Null, equi_condition());
    request = selecting(
        request,
        &[(
            cast_to(ExasolType::WIDEST_VARCHAR, table_col("CUSTOMER", "C_NAME")),
            ExasolType::WIDEST_VARCHAR,
        )],
    );

    let projection = broadcast_projection(&request);
    let (projection, _types) = direct_columns(&projection);

    assert_eq!(
        projection.len(),
        1,
        "a function_scalar_cast select-list item must not fall back to the two-table \
         full base row: {projection:?}"
    );
    assert!(
        matches!(projection[0], ProjectionItem::Expr { .. }),
        "a rendered CAST expression must be an Expr projection item, not a bare Column: \
         {projection:?}"
    );
}

#[test]
fn join_projection_string_fn_converts_integer_and_declines_unrenderable_arity() {
    let request = join_request(Json::Null, equi_condition());

    let mut coerce_request = request.clone();
    coerce_request = selecting(
        coerce_request,
        &[(
            scalar_fn("UPPER", [table_col("CUSTOMER", "C_CUSTKEY")]),
            ExasolType::WIDEST_VARCHAR,
        )],
    );
    let projection = broadcast_projection(&coerce_request);
    let (projection, _types) = direct_columns(&projection);
    assert_eq!(
        projection.len(),
        1,
        "UPPER(C_CUSTKEY) must project a single expression, not the full two-table \
         row: {projection:?}"
    );
    let ProjectionItem::Expr { expr } = &projection[0] else {
        panic!("must be a rendered expression, not a bare column: {projection:?}");
    };
    assert!(
        expr.contains(r#"upper(CAST(CAST("LHS_T0"."C_CUSTKEY" AS DECIMAL(38,0)) AS VARCHAR))"#),
        "UPPER's integer argument must render through the canonical integer text: {expr}"
    );

    let mut decline_request = request.clone();
    decline_request = selecting(
        decline_request,
        &[(
            scalar_fn(
                "INSTR",
                [table_col("CUSTOMER", "C_NAME"), str_lit("b"), num_lit(3)],
            ),
            ExasolType::decimal(18, 0),
        )],
    );
    let projection = broadcast_projection(&decline_request);
    let wrapped = projection == RowProjection::Wrapped;
    let (projection, _types) = direct_columns(&projection);
    assert!(
        wrapped,
        "the arity-decline INSTR must decline the broadcast projection, not render a \
         truncated strpos: {projection:?}"
    );
}

#[test]
fn join_projection_like_guard_reaches_join_select_list() {
    let request = join_request(Json::Null, equi_condition());

    let mut string_request = request.clone();
    string_request = selecting(
        string_request,
        &[(
            like(table_col("CUSTOMER", "C_NAME"), "A%"),
            ExasolType::Boolean,
        )],
    );
    let projection = broadcast_projection(&string_request);
    let wrapped = projection == RowProjection::Wrapped;
    let (projection, _types) = direct_columns(&projection);
    assert!(
        !wrapped,
        "a VARCHAR subject must keep the broadcast projection, not wrap to the \
         full row: {projection:?}"
    );
    assert_eq!(
        projection.len(),
        1,
        "C_NAME LIKE 'A%' must project a single expression, not the full two-table \
         row: {projection:?}"
    );
    let ProjectionItem::Expr { expr } = &projection[0] else {
        panic!("must be a rendered expression, not a bare column: {projection:?}");
    };
    assert!(
        expr.contains(r#""LHS_T0"."C_NAME""#) && expr.contains("LIKE"),
        "the VARCHAR subject must render as a LIKE expression over C_NAME: {expr}"
    );

    let mut decline_request = request.clone();
    decline_request = selecting(
        decline_request,
        &[(
            like(table_col("ORDERS", "O_ORDERDATE"), "1%"),
            ExasolType::Boolean,
        )],
    );
    let projection = broadcast_projection(&decline_request);
    let wrapped = projection == RowProjection::Wrapped;
    let (projection, _types) = direct_columns(&projection);
    assert!(
        wrapped,
        "the wrapping flag is what moves the select list to an Exasol SELECT over the \
         broadcast fan-out; a DATE-subject LIKE must set it: \
         {projection:?}"
    );
}

#[test]
fn fan_out_filter_of_one_leg_attributes_conjuncts_to_owning_leg() {
    let name = string_equal("CUSTOMER", "C_NAME", "ACME");
    let date = compare(
        "predicate_greater",
        table_col("ORDERS", "O_ORDERDATE"),
        date_lit("1995-01-01"),
    );
    let filter = and([name.clone(), date.clone()]);

    let legs = customer_orders_legs();
    assert_eq!(fan_out_filter(&ast(&filter), &legs, 0), Some(ast(&name)));
    assert_eq!(fan_out_filter(&ast(&filter), &legs, 1), Some(ast(&date)));
}

/// Pruning or pre-filtering a NULL-padded leg would turn its rejected rows into NULL-padded ones.
#[test]
fn fan_out_filter_of_a_null_padded_leg_is_none() {
    let name = string_equal("CUSTOMER", "C_NAME", "ACME");
    let date = compare(
        "predicate_greater",
        table_col("ORDERS", "O_ORDERDATE"),
        date_lit("1995-01-01"),
    );
    let filter = ast(&and([name.clone(), date]));

    let legs = customer_orders_legs_joined("left_outer");
    assert_eq!(fan_out_filter(&filter, &legs, 0), Some(ast(&name)));
    assert_eq!(fan_out_filter(&filter, &legs, 1), None);
}

#[test]
fn fan_out_filter_of_one_leg_withholds_cross_leg_and_or_conjuncts() {
    let filter = and([
        predicate_equal(
            table_col("CUSTOMER", "C_CUSTKEY"),
            table_col("ORDERS", "O_CUSTKEY"),
        ),
        string_equal("CUSTOMER", "C_NAME", "ACME"),
    ]);
    let legs = customer_orders_legs();
    assert_eq!(
        fan_out_filter(&ast(&filter), &legs, 0),
        Some(ast(&string_equal("CUSTOMER", "C_NAME", "ACME"))),
        "the cross-table conjunct must NOT be pushed to CUSTOMER"
    );
    assert!(
        fan_out_filter(&ast(&filter), &legs, 1).is_none(),
        "ORDERS is only referenced by the cross-leg conjunct, so nothing is leg-local to it"
    );

    let or_filter = or([
        string_equal("CUSTOMER", "C_NAME", "ACME"),
        compare(
            "predicate_greater",
            table_col("ORDERS", "O_ORDERDATE"),
            date_lit("1995-01-01"),
        ),
    ]);
    assert!(fan_out_filter(&ast(&or_filter), &legs, 0).is_none());
    assert!(fan_out_filter(&ast(&or_filter), &legs, 1).is_none());

    let one_side_or = or([
        string_equal("CUSTOMER", "C_NAME", "ACME"),
        string_equal("CUSTOMER", "C_NAME", "GLOBEX"),
    ]);
    assert!(
        fan_out_filter(&ast(&one_side_or), &legs, 0).is_some(),
        "an OR over one leg alone is leg-local and prunable"
    );
    assert!(fan_out_filter(&ast(&one_side_or), &legs, 1).is_none());
}

#[test]
fn fan_out_filter_of_one_leg_handles_a_single_conjunct() {
    let single = string_equal("CUSTOMER", "C_NAME", "ACME");
    let legs = customer_orders_legs();
    assert!(fan_out_filter(&ast(&single), &legs, 0).is_some());
    assert!(fan_out_filter(&ast(&single), &legs, 1).is_none());
}

#[test]
fn fan_out_filter_of_one_leg_attributes_shared_column_by_leg_not_name() {
    let id = compare("predicate_greater", table_col("EVENTS", "ID"), num_lit(5));
    let label = string_equal("LABELS", "LABEL", "x");
    let filter = and([id.clone(), label.clone()]);

    let legs = legs_of(&["EVENTS", "LABELS"]);
    assert_eq!(fan_out_filter(&ast(&filter), &legs, 0), Some(ast(&id)));
    assert_eq!(
        fan_out_filter(&ast(&filter), &legs, 1),
        Some(ast(&label)),
        "the EVENTS.ID predicate must NOT be applied to LABELS despite the shared name"
    );
}

#[test]
fn leg_local_conjunct_reaches_only_its_own_occurrence_leg() {
    let filter = and([
        compare(
            "predicate_greater",
            aliased_col("FACT_ORDERS", "A", "O_ORDERKEY"),
            num_lit(5),
        ),
        predicate_equal(aliased_col("FACT_ORDERS", "B", "O_ORDERKEY"), num_lit(7)),
    ]);
    let legs = self_join_legs();
    let fact_orders = column_types(&[("O_ORDERKEY", ExasolType::decimal(20, 0))]);

    let occurrence_a = scan_filter_sql(
        &fan_out_filter(&ast(&filter), &legs, 0).expect("occurrence A's conjunct is leg-local"),
        &fact_orders,
    )
    .expect("renders");
    assert!(
        occurrence_a.contains('5') && !occurrence_a.contains('7'),
        "occurrence A's leg-local filter must carry only its own conjunct: {occurrence_a}"
    );

    let occurrence_b = scan_filter_sql(
        &fan_out_filter(&ast(&filter), &legs, 1).expect("occurrence B's conjunct is leg-local"),
        &fact_orders,
    )
    .expect("renders");
    assert!(
        occurrence_b.contains('7') && !occurrence_b.contains('5'),
        "occurrence B's leg-local filter must NOT receive occurrence A's conjunct despite the \
         shared table name: {occurrence_b}"
    );
}

fn orders_local_rendering_conjunct() -> Json {
    compare(
        "predicate_greater",
        aliased_col("FACT_ORDERS", "O", "O_ORDERDATE"),
        date_lit("1995-01-01"),
    )
}

/// `screen_leg_filter` over the ORDERS leg of the customer-orders join.
fn screen_orders(filter: &Expr) -> (Option<String>, Option<Expr>) {
    let fixture = parsed(&join_request(Json::Null, equi_condition()));
    screen_leg_filter(filter, &fixture.table_types("ORDERS"), &test_context())
        .expect("every column of the leg filter binds the leg")
}

#[test]
fn screen_leg_filter_renders_the_accepted_set_bare() {
    let filter = and([
        like(table_col("ORDERS", "O_CUSTKEY"), "1%"),
        orders_local_rendering_conjunct(),
    ]);

    let (leg, declined) = screen_orders(&ast(&filter));

    assert_eq!(declined, None);
    let leg = leg.expect("an all-accepted side-local set must reach its leg");
    assert!(
        leg.contains("O_CUSTKEY") && leg.contains("O_ORDERDATE"),
        "both accepted conjuncts must reach the leg: {leg}"
    );
    assert!(
        !leg.contains(r#""O"."#),
        "the leg filter must be bare, never alias-qualified: {leg}"
    );
}

#[test]
fn screen_leg_filter_keeps_accepted_conjuncts_beside_a_declined_one() {
    let date_like = like(table_col("ORDERS", "O_ORDERDATE"), "1995%");
    let filter = and([
        date_like.clone(),
        like(table_col("ORDERS", "O_CUSTKEY"), "1%"),
    ]);

    let (leg, declined) = screen_orders(&ast(&filter));

    let leg = leg.expect("the integer LIKE stays in the scan");
    assert!(
        leg.contains("O_CUSTKEY") && !leg.contains("O_ORDERDATE"),
        "{leg}"
    );
    assert_eq!(
        declined,
        Some(ast(&date_like)),
        "the declined half is the raw tree"
    );
}

#[test]
fn leg_pruning_input_keeps_the_conjunct_the_scan_declines() {
    let date_like = like(table_col("ORDERS", "O_ORDERDATE"), "1995%");
    let custkey_like = like(table_col("ORDERS", "O_CUSTKEY"), "1%");
    let filter = and([date_like.clone(), custkey_like.clone()]);

    let pruning = fan_out_filter(&ast(&filter), &customer_orders_legs(), 1)
        .expect("both conjuncts are ORDERS-leg-local");
    let (_, declined) = screen_orders(&pruning);

    assert_eq!(declined, Some(ast(&date_like)));
    assert_eq!(
        pruning,
        ast(&and([date_like, custkey_like])),
        "pruning keeps the declined conjunct, raw"
    );
}

#[test]
fn screen_leg_filter_declines_whole_set_when_no_conjunct_survives() {
    let filter = and([
        like(table_col("ORDERS", "O_ORDERDATE"), "1995%"),
        declined_second_predicate(table_col("ORDERS", "O_ORDERDATE")),
    ]);

    let (leg, declined) = screen_orders(&ast(&filter));

    assert_eq!(leg, None);
    assert_eq!(declined, Some(ast(&filter)));
}

#[test]
fn screen_leg_filter_uses_owning_side_types_for_shared_column_name() {
    let dated_filter = like(table_col("DATED", "SHARED_KEY"), "1995%");
    let numbered_filter = like(table_col("NUMBERED", "SHARED_KEY"), "1995%");
    let screen = |filter: &Json, exa_type: ExasolType| {
        screen_leg_filter(
            &ast(filter),
            &column_types(&[("SHARED_KEY", exa_type)]),
            &test_context(),
        )
        .expect("every column of the leg filter binds the leg")
    };

    assert_eq!(
        screen(&dated_filter, ExasolType::Date),
        (None, Some(ast(&dated_filter))),
        "a DATE's text depends on NLS_DATE_FORMAT, so the DATE side declines"
    );
    let (numeric_leg, numeric_declined) = screen(&numbered_filter, ExasolType::decimal(20, 0));
    assert!(numeric_leg.is_some_and(|sql| sql.contains("SHARED_KEY")));
    assert_eq!(numeric_declined, None);
}

const CUSTOMER_COLUMNS: [(&str, ExasolType); 4] = [
    ("C_CUSTKEY", ExasolType::decimal(20, 0)),
    ("C_NAME", ExasolType::varchar(100)),
    ("C_ADDRESS", ExasolType::varchar(100)),
    ("C_PHONE", ExasolType::varchar(20)),
];

const ORDERS_COLUMNS: [(&str, ExasolType); 2] = [
    ("O_ORDERKEY", ExasolType::decimal(20, 0)),
    ("O_CUSTKEY", ExasolType::decimal(20, 0)),
];

const REFUSAL_REASON: &str = "the reader cannot render this column";

/// CUSTOMER's and ORDERS' columns, refusing each column `refused` names.
fn customer_orders_columns(refused: &[&str]) -> [ColumnTypes; 2] {
    let table = |name: &str, columns: &[(&str, ExasolType)]| {
        virtual_table(name)
            .columns_refusing(columns, refused, REFUSAL_REASON)
            .column_types()
    };
    [
        table("CUSTOMER", &CUSTOMER_COLUMNS),
        table("ORDERS", &ORDERS_COLUMNS),
    ]
}

/// A [`leg_emission`] case: the contract, the clauses above the leg, the leg, the refused columns,
/// and the emitted column names or a phrase of the error.
type LegEmissionCase<'a> = (
    &'a str,
    OutputContract,
    &'a [&'a Json],
    usize,
    &'a [&'a str],
    Result<&'a [&'a str], &'a str>,
);

/// A [`fan_out_emission`] case: the clauses above the fan-out, the preferred and the refused
/// columns, and the names each of the two legs emits.
type FanOutEmissionCase<'a> = (
    &'a str,
    &'a [&'a Json],
    &'a [&'a str],
    &'a [&'a str],
    [&'a [&'a str]; 2],
);

/// Each emission's column names, or the error message.
fn emitted_names(emitted: Result<Vec<Emitted>, UdfError>) -> Result<Vec<Vec<String>>, String> {
    emitted
        .map(|legs| {
            legs.iter()
                .map(|leg| {
                    leg.columns()
                        .iter()
                        .map(|(column, _)| column.name.clone())
                        .collect()
                })
                .collect()
        })
        .map_err(user_message)
}

#[test]
fn a_leg_emits_the_columns_named_above_it_or_one_readable_placeholder() {
    let condition = predicate_equal(
        table_col("CUSTOMER", "C_CUSTKEY"),
        table_col("ORDERS", "O_CUSTKEY"),
    );
    let name = table_col("CUSTOMER", "C_NAME");
    let address_filter = string_equal("CUSTOMER", "C_ADDRESS", "z");
    let order_key = table_col("ORDERS", "O_ORDERKEY");
    let legs = customer_orders_legs();
    use OutputContract::{AnyOneColumn, WholeRow};
    // The emission reads the items from the clauses above the leg, never from the contract.
    let items = || OutputContract::Items(Vec::new());
    let cases: [LegEmissionCase; 11] = [
        (
            "named columns keep the declaration order",
            items(),
            &[&name, &condition, &address_filter],
            0,
            &[],
            Ok(&["C_CUSTKEY", "C_NAME", "C_ADDRESS"]),
        ),
        (
            "a leg emits only its own columns",
            items(),
            &[&name, &condition],
            1,
            &[],
            Ok(&["O_CUSTKEY"]),
        ),
        (
            "SELECT * emits every declared column",
            WholeRow,
            &[&condition],
            0,
            &[],
            Ok(&["C_CUSTKEY", "C_NAME", "C_ADDRESS", "C_PHONE"]),
        ),
        (
            "SELECT * over a refused column the gate let through is an adapter error",
            WholeRow,
            &[&condition],
            0,
            &["C_ADDRESS"],
            Err("internal adapter error"),
        ),
        (
            "an empty select list still emits the named columns",
            AnyOneColumn,
            &[&condition],
            0,
            &["C_NAME"],
            Ok(&["C_CUSTKEY"]),
        ),
        (
            "an empty select list over an unnamed leg emits one column",
            AnyOneColumn,
            &[],
            0,
            &[],
            Ok(&["C_CUSTKEY"]),
        ),
        (
            "an unnamed leg skips a refused first column",
            AnyOneColumn,
            &[],
            0,
            &["C_CUSTKEY"],
            Ok(&["C_NAME"]),
        ),
        (
            "a leg only the other leg's clauses name emits one column, not its row",
            items(),
            &[&order_key],
            0,
            &["C_NAME"],
            Ok(&["C_CUSTKEY"]),
        ),
        (
            "an unnamed second leg skips a refused first column",
            items(),
            &[&name],
            1,
            &["O_ORDERKEY"],
            Ok(&["O_CUSTKEY"]),
        ),
        (
            "a named refused column is an adapter error",
            items(),
            &[&name],
            0,
            &["C_NAME"],
            Err("internal adapter error"),
        ),
        (
            "a leg with no readable column fails",
            AnyOneColumn,
            &[],
            1,
            &["O_ORDERKEY", "O_CUSTKEY"],
            Err("no readable column"),
        ),
    ];
    for (case, output, above, leg, refused, expected) in cases {
        let columns = customer_orders_columns(refused);
        let above: Vec<Expr> = above.iter().map(|node| ast(node)).collect();
        let above: Vec<&Expr> = above.iter().collect();
        let emitted = leg_emission(&output, &above, &legs, leg, &columns[leg]);
        match (emitted_names(emitted.map(|leg| vec![leg])), expected) {
            (Ok(names), Ok(expected)) => assert_eq!(names, [expected], "{case}"),
            (Err(message), Err(fragment)) => {
                assert!(message.contains(fragment), "{case}: {message}")
            }
            (actual, expected) => panic!("{case}: got {actual:?}, expected {expected:?}"),
        }
    }
}

#[test]
fn a_fan_out_over_several_legs_emits_one_placeholder_for_all_of_them() {
    let name = table_col("CUSTOMER", "C_NAME");
    let order_key = table_col("ORDERS", "O_ORDERKEY");
    let legs = customer_orders_legs();
    let cases: [FanOutEmissionCase; 5] = [
        (
            "a leg no clause names emits nothing beside a named leg",
            &[&order_key],
            &[],
            &[],
            [&[], &["O_ORDERKEY"]],
        ),
        (
            "each leg emits its named columns",
            &[&order_key, &name],
            &[],
            &[],
            [&["C_NAME"], &["O_ORDERKEY"]],
        ),
        (
            "no named column: the first leg emits a preferred column",
            &[],
            &["C_ADDRESS"],
            &[],
            [&["C_ADDRESS"], &[]],
        ),
        (
            "no named and no preferred column: the first readable column",
            &[],
            &[],
            &["C_CUSTKEY"],
            [&["C_NAME"], &[]],
        ),
        (
            "a refused preferred column is skipped",
            &[],
            &["C_CUSTKEY", "C_PHONE"],
            &["C_CUSTKEY"],
            [&["C_PHONE"], &[]],
        ),
    ];
    for (case, above, prefer, refused, expected) in cases {
        let columns = customer_orders_columns(refused);
        let prefer = columns[0].narrowed(|column| prefer.contains(&column.name.as_str()));
        let above: Vec<Expr> = above.iter().map(|node| ast(node)).collect();
        let above: Vec<&Expr> = above.iter().collect();
        let emitted = fan_out_emission(
            &OutputContract::Items(Vec::new()),
            &above,
            &legs,
            &[(0, &columns[0]), (1, &columns[1])],
            &prefer,
        );
        assert_eq!(
            emitted_names(emitted),
            Ok(expected
                .iter()
                .map(|leg| leg.iter().map(|name| name.to_string()).collect())
                .collect()),
            "{case}"
        );
    }
}

#[test]
fn side_fan_out_pushes_side_local_filter_into_common_blob() {
    let orders_table = virtual_table("ORDERS").build();
    let side = resolved_side(&orders_table, vec![("s3://w/o-0.parquet", 100)]);
    let cols = vec![("O_ORDERDATE".to_string(), ExasolType::Date)];
    let fan_out = |filter: Option<String>| {
        let sql = build_side_fan_out_sql(
            &side,
            &emitting(&column_types(&cols)),
            filter,
            &two_scan_tuning(),
        )
        .expect("selecting the wire storage must succeed");
        common_arg_literal(&sql).to_string()
    };

    let common = fan_out(Some(r#""O_ORDERDATE" > DATE '1995-01-01'"#.to_string()));
    assert!(
        common.contains("\"filter\"") && common.contains("O_ORDERDATE"),
        "{common}"
    );
    let common_none = fan_out(None);
    assert!(!common_none.contains("\"filter\""), "{common_none}");
}

#[test]
fn side_fan_out_routes_through_distributor_scalar_scan_no_wrapper() {
    let orders_table = virtual_table("ORDERS").build();
    let side = resolved_side(
        &orders_table,
        vec![("s3://w/o-0.parquet", 100), ("s3://w/o-1.parquet", 100)],
    );
    let cols = vec![("O_CUSTKEY".to_string(), ExasolType::decimal(20, 0))];
    let tuning = PushdownContext {
        cluster_nodes: 2,
        ..two_scan_tuning()
    };
    let sql = build_side_fan_out_sql(&side, &emitting(&column_types(&cols)), None, &tuning)
        .expect("selecting the wire storage must succeed");

    assert!(
        !sql.contains("SELECT * FROM ("),
        "the leg must not use a SELECT * materialization wrapper: {sql}"
    );
    assert!(
        sql.starts_with("SELECT SCAN("),
        "the leg is the outer ungrouped scalar scan itself: {sql}"
    );
    assert!(
        sql.contains("DISTRIBUTE(files) FROM (VALUES")
            && sql.contains("AS shards(shard_key, files) GROUP BY shard_key"),
        "the leg's fan-out GROUP BY shard_key must live in the distributor: {sql}"
    );
}

#[test]
fn broadcast_fact_side_uses_distributor_scalar_scan() {
    let lineitem_table = virtual_table("LINEITEM").build();
    let orders_table = virtual_table("ORDERS").build();
    let fact = resolved_side(
        &lineitem_table,
        vec![("s3://w/l-0.parquet", 1000), ("s3://w/l-1.parquet", 1000)],
    );
    let dimension = resolved_side(&orders_table, vec![("s3://w/o-0.parquet", 10)]);
    let (sides, pair) = broadcast_sides(fact, dimension, 1);
    let rendered = rendered_join(
        r#""LHS_T0"."L_ORDERKEY" = "LHS_T1"."O_ORDERKEY""#,
        &[ProjectedColumn {
            item: ProjectionItem::Column(ColumnRef::qualified("LHS_T0", "L_ORDERKEY")),
            exa_type: ExasolType::decimal(20, 0),
        }],
    );
    let tuning = PushdownContext {
        cluster_nodes: 2,
        ..two_scan_tuning()
    };
    let sql = build_pair_fan_out_sql(&sides, &pair, &rendered, &tuning)
        .expect("selecting the wire storage must succeed")
        .expect("an unbounded broadcast join must build");

    assert!(
        !sql.contains("SELECT * FROM ("),
        "the broadcast fact side must not use a SELECT * wrapper: {sql}"
    );
    assert!(
        sql.starts_with("SELECT SCAN("),
        "the fact side is the outer ungrouped scalar scan itself: {sql}"
    );
    assert!(
        sql.contains("AS shards(shard_key, files) GROUP BY shard_key"),
        "the fact side fans out via the nested shard_key distributor: {sql}"
    );
}

#[test]
fn pair_scan_replaces_native_table_alias_in_filter_with_leg_alias() {
    let mut request = join_request(Json::Null, equi_condition());
    request["pushdownRequest"]["filter"] = compare(
        "predicate_greater",
        aliased_col("ORDERS", "O", "O_ORDERDATE"),
        date_lit("1995-01-01"),
    );
    let rendered = rendered_pair(&request).expect("an equi-join renders");
    let filter = rendered.filter.expect("filter renders");
    assert!(
        filter.contains(r#""LHS_T1"."O_ORDERDATE""#),
        "the filter must reference the column on its leg's relation: {filter}"
    );
    assert!(
        !filter.contains(r#""O"."O_ORDERDATE""#),
        "Exasol's native tableAlias names no relation of the scan's join: {filter}"
    );
}

#[test]
fn pair_scan_replaces_native_table_alias_in_condition_with_leg_alias() {
    let condition = predicate_equal(
        aliased_col("CUSTOMER", "C", "C_CUSTKEY"),
        aliased_col("ORDERS", "O", "O_CUSTKEY"),
    );
    let request = join_request(Json::Null, condition);
    let rendered = rendered_pair(&request).expect("an equi-join must render, not decline");
    assert_eq!(
        rendered.condition,
        r#"("LHS_T0"."C_CUSTKEY" = "LHS_T1"."O_CUSTKEY")"#
    );
}

#[test]
fn pair_scan_replaces_native_table_alias_in_projection_with_leg_alias() {
    let mut request = join_request(Json::Null, equi_condition());
    request = selecting(
        request,
        &[(
            scalar_fn(
                "MULT",
                [aliased_col("ORDERS", "O", "O_CUSTKEY"), num_lit(2)],
            ),
            ExasolType::WIDEST_VARCHAR,
        )],
    );
    let rendered = rendered_pair(&request).expect("an equi-join renders");
    assert_eq!(rendered.projection.len(), 1, "{:?}", rendered.projection);
    match &rendered.projection[0].item {
        ProjectionItem::Expr { expr } => {
            assert_eq!(expr, r#"("LHS_T1"."O_CUSTKEY" * 2)"#);
        }
        other => panic!("expected an Expr projection item, got {other:?}"),
    }
}

#[test]
fn unified_join_pushes_each_leg_local_filter_into_its_fan_out() {
    let request = with_identifier_notes(
        pushdown_request(
            "CUSTOMER",
            &[
                ("C_CUSTKEY", ExasolType::decimal(20, 0)),
                ("C_NAME", ExasolType::varchar(100)),
                ("C_ADDRESS", ExasolType::varchar(100)),
            ],
        )
        .table(
            "ORDERS",
            &[
                ("O_CUSTKEY", ExasolType::decimal(20, 0)),
                ("O_ORDERDATE", ExasolType::Date),
                ("O_TOTALPRICE", ExasolType::decimal(20, 2)),
            ],
        )
        .field("type", serde_json::json!("select"))
        .field("from", customer_orders_join())
        .filter(and([
            string_equal("CUSTOMER", "C_NAME", "ACME"),
            compare(
                "predicate_greater",
                table_col("ORDERS", "O_ORDERDATE"),
                date_lit("1995-01-01"),
            ),
        ]))
        .column(table_col("CUSTOMER", "C_NAME"))
        .column(table_col("ORDERS", "O_ORDERDATE"))
        .request_field("schemaMetadataInfo", serde_json::json!({"properties": {}}))
        .build()
        .0,
        &[("CUSTOMER", "lh.customer"), ("ORDERS", "lh.orders")],
    );

    let sql = n_scan_sql_over(
        &parsed_pushdown(&request),
        &parsed(&request).join(),
        &customer_orders_sides(&parsed(&request), 10, 100),
        &two_scan_tuning(),
    )
    .expect("unified wrapper must build");

    assert_eq!(
        sql.matches("\"filter\"").count(),
        2,
        "both fan-out legs must carry a side-local ScanSpec.filter: {sql}"
    );

    assert!(
        sql.contains("'ACME'") && sql.contains("'1995-01-01'"),
        "each leg's side-local conjunct must be pushed into its fan-out: {sql}"
    );
    assert!(
        !sql.contains(" WHERE "),
        "no cross-table residual conjunct remains, so the outer WHERE is omitted: {sql}"
    );
    assert!(
        sql.contains(r#"ON (("LHS_T0"."C_CUSTKEY" = "LHS_T1"."O_CUSTKEY"))"#),
        "the equi-condition attaches to the join point's ON clause: {sql}"
    );
}

/// Scenario: A filter on a binary column selects what native Exasol selects over the hex text
#[test]
fn both_join_paths_compare_a_hex_literal_on_a_binary_column_by_its_bytes() {
    let filter = string_equal("CUSTOMER", "C_NAME", "0a1b");
    let mut request = join_request(Json::Null, equi_condition());
    request["pushdownRequest"]["filter"] = filter.clone();
    let request = with_notes(
        request,
        "CUSTOMER",
        &[declared_note("C_NAME", nullable_field("c_name", "binary"))],
    );
    let fixture = parsed(&request);
    let sides = fixture.fileless_sides();

    let rendered = rendered_pair(&request).expect("must render");
    assert_eq!(
        rendered.filter.as_deref(),
        Some(r#"("LHS_T0"."_LH_BYTES_C_NAME" = X'0a1b')"#)
    );

    let (leg, declined) = screen_leg_filter(&ast(&filter), &sides[0].column_types, &test_context())
        .expect("every column of the leg filter binds the leg");
    assert!(declined.is_none(), "{declined:?}");
    assert_eq!(leg.as_deref(), Some(r#"("_LH_BYTES_C_NAME" = X'0a1b')"#));
}

#[test]
fn placement_puts_each_conjunct_in_exactly_one_fan_out_or_the_residual() {
    let legs = legs_of(&["CUSTOMER", "ORDERS", "LINEITEM"]);
    let customer_orders = predicate_equal(
        table_col("CUSTOMER", "C_CUSTKEY"),
        table_col("ORDERS", "O_CUSTKEY"),
    );
    let orders_lineitem = predicate_equal(
        table_col("ORDERS", "O_ORDERKEY"),
        table_col("LINEITEM", "L_ORDERKEY"),
    );
    let customer_local = string_equal("CUSTOMER", "C_NAME", "ACME");
    let orders_local = compare(
        "predicate_greater",
        table_col("ORDERS", "O_TOTAL"),
        num_lit(5),
    );
    let lineitem_local = compare("predicate_less", table_col("LINEITEM", "L_QTY"), num_lit(9));
    let in_pair = compare(
        "predicate_less",
        table_col("ORDERS", "O_DATE"),
        table_col("LINEITEM", "L_SHIPDATE"),
    );
    let across = compare(
        "predicate_less",
        table_col("CUSTOMER", "C_SINCE"),
        table_col("LINEITEM", "L_SHIPDATE"),
    );
    let filter = and([
        customer_local.clone(),
        orders_local.clone(),
        lineitem_local.clone(),
        in_pair.clone(),
        across.clone(),
        bool_lit(true),
    ]);
    let [
        customer_orders,
        orders_lineitem,
        customer_local,
        orders_local,
        lineitem_local,
        in_pair,
        across,
        filter,
        true_literal,
    ] = [
        customer_orders,
        orders_lineitem,
        customer_local,
        orders_local,
        lineitem_local,
        in_pair,
        across,
        filter,
        bool_lit(true),
    ]
    .map(|node| ast(&node));
    let conditions = inner_chain([customer_orders.clone(), orders_lineitem.clone()]);

    let pair = JoinPlan::broadcasting(3, &LegGroup::pair(2, 1));
    let placement = place_conditions(Some(&filter), &conditions, &legs, &pair, &[]);
    assert_eq!(placement.pair_condition, Some(orders_lineitem.clone()));
    assert_eq!(placement.on, [vec![], vec![customer_orders.clone()]]);
    assert_eq!(
        placement.local,
        [
            Some(customer_local.clone()),
            Some(Expr::And(vec![
                orders_local.clone(),
                lineitem_local.clone(),
                in_pair.clone(),
                true_literal.clone(),
            ])),
        ]
    );
    assert_eq!(placement.residual, Some(across.clone()));

    let n_scan = place_conditions(Some(&filter), &conditions, &legs, &JoinPlan::n_scan(3), &[]);
    assert_eq!(n_scan.pair_condition, None);
    assert_eq!(
        n_scan.on,
        [vec![], vec![customer_orders], vec![orders_lineitem]]
    );
    assert_eq!(
        n_scan.local,
        [
            Some(customer_local),
            Some(orders_local),
            Some(lineitem_local)
        ]
    );
    assert_eq!(
        n_scan.residual,
        Some(Expr::And(vec![in_pair, across, true_literal]))
    );
}

/// `(CUSTOMER LEFT JOIN ORDERS) JOIN LINEITEM`. Beside the outer join no condition splits or
/// moves: the pair's scan runs its node's whole `ON`, and a WHERE conjunct over the padded leg
/// runs after that join, in the pair's filter or in Exasol's WHERE. The `ON` conjunct that reads
/// the padded leg alone is also that leg's own scan filter.
#[test]
fn beside_an_outer_join_every_condition_stays_whole_on_its_node() {
    let recent_orders = compare(
        "predicate_greater",
        table_col("ORDERS", "O_ORDERKEY"),
        num_lit(5),
    );
    let customer_orders = ast(&and([
        equi_condition(),
        string_equal("CUSTOMER", "C_NAME", "ACME"),
        recent_orders.clone(),
    ]));
    let orders_lineitem = ast(&orders_lineitem_condition());
    let orders_unmatched = ast(&is_null(table_col("ORDERS", "O_CUSTKEY")));
    let nodes = left_deep([
        (JoinKind::LeftOuter, customer_orders.clone()),
        (JoinKind::Inner, orders_lineitem.clone()),
    ]);
    let three_legs = parsed(&three_table_join_request());
    let legs = DetectedJoin {
        tables: three_legs.join().tables,
        nodes: nodes.clone(),
    }
    .legs();
    let filter = Some(&orders_unmatched);

    let pair = JoinPlan::broadcasting(3, &LegGroup::left_outer_pair(0, 1));
    let broadcast = place_conditions(filter, &nodes, &legs, &pair, &[]);
    assert_eq!(broadcast.layout, JoinLayout::Tree);
    assert_eq!(broadcast.pair_condition, Some(customer_orders.clone()));
    assert_eq!(broadcast.on, [vec![], vec![orders_lineitem.clone()]]);
    assert_eq!(broadcast.local, [Some(orders_unmatched.clone()), None]);
    assert_eq!(broadcast.on_local, [None, None]);
    assert_eq!(broadcast.residual, None);

    let n_scan = place_conditions(filter, &nodes, &legs, &JoinPlan::n_scan(3), &[]);
    assert_eq!(n_scan.pair_condition, None);
    assert_eq!(
        n_scan.on,
        [vec![], vec![customer_orders], vec![orders_lineitem]]
    );
    assert_eq!(n_scan.local, [None, None, None]);
    assert_eq!(n_scan.on_local, [None, Some(ast(&recent_orders)), None]);
    assert_eq!(n_scan.residual, Some(orders_unmatched));
}

/// `(CUSTOMER LEFT JOIN ORDERS) JOIN LINEITEM`, each leg under a row filter. A row filter runs in
/// its leg's fan-out scan, except the one of the leg a broadcast pair NULL-pads: the pair's filter
/// runs after its join, so that leg's row filter joins the pair's condition instead.
#[test]
fn a_row_filter_runs_in_its_legs_scan_or_in_the_condition_of_the_pair_that_pads_it() {
    let customer_orders = ast(&equi_condition());
    let orders_lineitem = ast(&orders_lineitem_condition());
    let [customer_row, orders_row, lineitem_row] = [
        string_equal("CUSTOMER", "C_NAME", "ACME"),
        compare(
            "predicate_greater",
            table_col("ORDERS", "O_ORDERKEY"),
            num_lit(5),
        ),
        compare(
            "predicate_less",
            table_col("LINEITEM", "L_ORDERKEY"),
            num_lit(9),
        ),
    ]
    .map(|node| ast(&node));
    let row_filters = [
        Some(customer_row.clone()),
        Some(orders_row.clone()),
        Some(lineitem_row.clone()),
    ];
    let three_legs = parsed(&three_table_join_request());
    let placed = |kinds: [JoinKind; 2], plan: &JoinPlan| {
        let nodes = left_deep([
            (kinds[0], customer_orders.clone()),
            (kinds[1], orders_lineitem.clone()),
        ]);
        let legs = DetectedJoin {
            tables: three_legs.join().tables,
            nodes: nodes.clone(),
        }
        .legs();
        place_conditions(None, &nodes, &legs, plan, &row_filters)
    };
    let outer = [JoinKind::LeftOuter, JoinKind::Inner];
    let inner = [JoinKind::Inner, JoinKind::Inner];

    let padded = placed(
        outer,
        &JoinPlan::broadcasting(3, &LegGroup::left_outer_pair(0, 1)),
    );
    assert_eq!(
        padded.pair_condition,
        Some(Expr::And(vec![customer_orders.clone(), orders_row.clone()]))
    );
    assert_eq!(
        padded.row_filters,
        [Some(customer_row.clone()), Some(lineitem_row.clone())]
    );

    let n_scan = placed(outer, &JoinPlan::n_scan(3));
    assert_eq!(n_scan.pair_condition, None);
    assert_eq!(
        n_scan.row_filters, row_filters,
        "a NULL-padded plain fan-out filters itself"
    );

    let inner_pair = placed(inner, &JoinPlan::broadcasting(3, &LegGroup::pair(2, 1)));
    assert_eq!(inner_pair.pair_condition, Some(orders_lineitem.clone()));
    assert_eq!(
        inner_pair.row_filters,
        [
            Some(customer_row),
            Some(Expr::And(vec![orders_row, lineitem_row]))
        ]
    );
}
