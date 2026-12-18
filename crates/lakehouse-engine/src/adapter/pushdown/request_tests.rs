use super::*;
use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::pushdown::test_support::{
    adapter_request, aliased_col, and, ast, col, compare, inner_join, is_not_null, left_outer_join,
    nullable_field, order_by_element, parse_pushdown, predicate_equal, str_lit, table_col,
    table_ref, table_ref_as,
};
use crate::adapter::virtual_table::test_support::virtual_table;
use crate::types::exasol_type::exasol_type_to_json;
use lakehouse_catalog::TableIdentifier;
use serde_json::json;

/// `base` with each of `fields` set.
fn with(mut base: Json, fields: Json) -> Json {
    for (key, value) in fields.as_object().expect("fields are an object") {
        base[key] = value.clone();
    }
    base
}

fn request(fields: Json) -> PushdownRequest {
    parse_pushdown(&with(json!({"selectListDataTypes": []}), fields)).expect("the fixture parses")
}

#[test]
fn limit_and_offset_are_read_from_the_limit_clause() {
    let cases = [
        (json!({}), None, 0),
        (json!({"numElements": 42, "offset": 3}), None, 0),
        (json!({"limit": {"numElements": 42}}), Some(42), 0),
        (
            json!({"limit": {"numElements": 12, "offset": 3}}),
            Some(12),
            3,
        ),
    ];
    for (fields, limit, offset) in cases {
        let pushdown = request(fields.clone());
        assert_eq!(pushdown.limit(), limit, "{fields}");
        assert_eq!(pushdown.offset(), offset, "{fields}");
    }
}

#[test]
fn a_json_null_clause_is_an_absent_clause() {
    let pushdown = request(json!({"filter": null, "having": null, "groupBy": null}));
    assert_eq!(pushdown.filter(), None);
    assert_eq!(pushdown.having(), None);
    assert!(pushdown.group_by().is_empty());
    assert_eq!(pushdown.expressions(&Clause::ALL).len(), 0);
}

#[test]
fn the_entry_is_chosen_by_name_not_by_position() {
    let request = adapter_request(&json!({
        "involvedTables": [
            {"name": "CUSTOMER", "adapterNotes": "{\"name\": \"lh.customer\"}"},
            {"name": "ORDERS", "adapterNotes": "{\"name\": \"lh.orders\"}"},
        ],
        "pushdownRequest": {"selectListDataTypes": []},
    }));
    let source = |name: &str| {
        request
            .involved_table(name)
            .map(|table| table.source.clone())
    };
    assert_eq!(
        source("ORDERS"),
        Some(TableIdentifier::iceberg("lh.orders"))
    );
    assert_eq!(
        source("CUSTOMER"),
        Some(TableIdentifier::iceberg("lh.customer"))
    );
}

#[test]
fn the_read_columns_of_a_table_are_the_columns_its_clauses_reference() {
    let text = ExasolType::WIDEST_VARCHAR;
    let declared = |source: &str, refused: Option<&str>| ColumnDeclaration {
        source_type: nullable_field(source, "utf8"),
        partition: None,
        refused: refused.map(str::to_string),
    };
    let sales = virtual_table("SALES")
        .declaration("ID", text, declared("id", None))
        .declaration("SHAPE", text, declared("Shape", Some("not read")))
        .declaration("STRASSE", text, declared("Straße", None))
        .declaration("NAME", text, declared("name", None));
    let sales_col = |name: &str| table_col("SALES", name);
    let typed = |count: usize| vec![exasol_type_to_json(&text); count];
    let over_sales = |pushdown: Json| {
        json!({
            "involvedTables": [sales.involved_json()],
            "pushdownRequest": with(json!({"type": "select", "from": table_ref("SALES")}), pushdown),
        })
    };

    for (case, request, expected) in [
        (
            "declared order, each once, the source name of a folded name",
            over_sales(json!({
                "selectList": [sales_col("STRASSE"), sales_col("ID"), sales_col("ID")],
                "selectListDataTypes": typed(3),
            })),
            &["id", "Straße"][..],
        ),
        (
            "a refused column in the filter, a column in ORDER BY",
            over_sales(json!({
                "selectList": [sales_col("ID")],
                "selectListDataTypes": typed(1),
                "filter": is_not_null(sales_col("SHAPE")),
                "orderBy": [order_by_element(sales_col("NAME"), true, true)],
            })),
            &["id", "Shape", "name"],
        ),
        (
            "SELECT * reads every declared column",
            over_sales(json!({"selectListDataTypes": typed(4)})),
            &["id", "Shape", "Straße", "name"],
        ),
    ] {
        let request = adapter_request(&request);
        let table = request.involved_table("SALES").expect("an involved table");

        assert_eq!(request.read_columns(table), expected, "{case}");
    }
}

#[test]
fn a_row_filters_columns_join_the_read_columns_once_each_in_declared_order() {
    let text = ExasolType::WIDEST_VARCHAR;
    let orders =
        virtual_table("ORDERS").columns(&[("ID", text), ("REGION", text), ("SECRET", text)]);
    let typed = |count: usize| vec![exasol_type_to_json(&text); count];
    let secret = ast(&is_not_null(col("SECRET")));
    let over_orders = |pushdown: Json| {
        json!({
            "involvedTables": [orders.involved_json()],
            "pushdownRequest": with(json!({"type": "select", "from": table_ref("ORDERS")}), pushdown),
        })
    };

    for (case, request, filter, expected) in [
        (
            "SELECT id under a filter on secret",
            over_orders(json!({
                "selectList": [table_col("ORDERS", "ID")],
                "selectListDataTypes": typed(1),
            })),
            Some(secret.clone()),
            &["id", "secret"][..],
        ),
        (
            "SELECT secret, id under a filter on secret",
            over_orders(json!({
                "selectList": [table_col("ORDERS", "SECRET"), table_col("ORDERS", "ID")],
                "selectListDataTypes": typed(2),
            })),
            Some(secret.clone()),
            &["id", "secret"],
        ),
        (
            "no column, as COUNT(*) reads, under a filter on secret",
            over_orders(json!({"selectList": [], "selectListDataTypes": []})),
            Some(secret),
            &["secret"],
        ),
        (
            "no column and no filter",
            over_orders(json!({"selectList": [], "selectListDataTypes": []})),
            None,
            &[],
        ),
    ] {
        let request = adapter_request(&request)
            .with_row_filters(vec![filter])
            .expect("a single-table request takes a row filter");
        let table = request.involved_table("ORDERS").expect("an involved table");

        assert_eq!(request.read_columns(table), expected, "{case}");
    }
}

/// Each case pairs a request under row filters with the request a user writes to get the same rows
/// by hand, the way Trino applies a row filter: on the table, before any join.
#[test]
fn a_row_filter_applies_to_each_reference_before_any_join() {
    let text = ExasolType::WIDEST_VARCHAR;
    let table = |name: &str| virtual_table(name).columns(&[("ID", text), ("REGION", text)]);
    let tables = [table("CUSTOMER"), table("ORDERS"), table("ITEM")];
    let eu = || ast(&compare("predicate_equal", col("REGION"), str_lit("EU")));
    let on_region = |table: &str, alias: Option<&str>| {
        let column = match alias {
            Some(alias) => aliased_col(table, alias, "REGION"),
            None => table_col(table, "REGION"),
        };
        predicate_equal(column, str_lit("EU"))
    };
    let ids =
        |left: &str, right: &str| predicate_equal(table_col(left, "ID"), table_col(right, "ID"));
    let request = |from: Json, filter: Option<Json>| {
        let mut pushdown = json!({
            "type": "select", "from": from, "selectList": [], "selectListDataTypes": [],
        });
        if let Some(filter) = filter {
            pushdown["filter"] = filter;
        }
        json!({
            "involvedTables": tables.iter().map(|t| t.involved_json()).collect::<Vec<_>>(),
            "pushdownRequest": pushdown,
        })
    };
    let only = |name: &str| {
        let position = ["CUSTOMER", "ORDERS", "ITEM"]
            .iter()
            .position(|t| *t == name);
        (0..3)
            .map(|i| (Some(i) == position).then(eu))
            .collect::<Vec<_>>()
    };
    let every = || vec![Some(eu()), Some(eu()), Some(eu())];
    let user_filter = compare("predicate_less", table_col("ORDERS", "ID"), str_lit("9"));

    for (case, under, filters, by_hand) in [
        (
            "one table: the WHERE",
            request(table_ref("ORDERS"), None),
            only("ORDERS"),
            request(table_ref("ORDERS"), Some(on_region("ORDERS", None))),
        ),
        (
            "one table with a WHERE: after the user's conjunct",
            request(table_ref("ORDERS"), Some(user_filter.clone())),
            only("ORDERS"),
            request(
                table_ref("ORDERS"),
                Some(and([user_filter.clone(), on_region("ORDERS", None)])),
            ),
        ),
        (
            "an inner join: the WHERE, for both sides",
            request(
                inner_join(
                    table_ref("CUSTOMER"),
                    table_ref("ORDERS"),
                    ids("CUSTOMER", "ORDERS"),
                ),
                None,
            ),
            every(),
            request(
                inner_join(
                    table_ref("CUSTOMER"),
                    table_ref("ORDERS"),
                    ids("CUSTOMER", "ORDERS"),
                ),
                Some(and([
                    on_region("CUSTOMER", None),
                    on_region("ORDERS", None),
                ])),
            ),
        ),
        (
            "a left outer join: the preserved side in the WHERE, the padded side in the ON",
            request(
                left_outer_join(
                    table_ref("CUSTOMER"),
                    table_ref("ORDERS"),
                    ids("CUSTOMER", "ORDERS"),
                ),
                None,
            ),
            every(),
            request(
                left_outer_join(
                    table_ref("CUSTOMER"),
                    table_ref("ORDERS"),
                    and([ids("CUSTOMER", "ORDERS"), on_region("ORDERS", None)]),
                ),
                Some(on_region("CUSTOMER", None)),
            ),
        ),
        (
            "a self left outer join: each reference under its own alias",
            request(
                left_outer_join(
                    table_ref_as("ORDERS", Some("X")),
                    table_ref_as("ORDERS", Some("Y")),
                    predicate_equal(
                        aliased_col("ORDERS", "X", "ID"),
                        aliased_col("ORDERS", "Y", "ID"),
                    ),
                ),
                None,
            ),
            only("ORDERS"),
            request(
                left_outer_join(
                    table_ref_as("ORDERS", Some("X")),
                    table_ref_as("ORDERS", Some("Y")),
                    and([
                        predicate_equal(
                            aliased_col("ORDERS", "X", "ID"),
                            aliased_col("ORDERS", "Y", "ID"),
                        ),
                        on_region("ORDERS", Some("Y")),
                    ]),
                ),
                Some(on_region("ORDERS", Some("X"))),
            ),
        ),
        (
            "a padded join of a join: each padded table in its innermost padding join's ON",
            request(
                left_outer_join(
                    table_ref("CUSTOMER"),
                    left_outer_join(
                        table_ref("ORDERS"),
                        table_ref("ITEM"),
                        ids("ORDERS", "ITEM"),
                    ),
                    ids("CUSTOMER", "ORDERS"),
                ),
                None,
            ),
            every(),
            request(
                left_outer_join(
                    table_ref("CUSTOMER"),
                    left_outer_join(
                        table_ref("ORDERS"),
                        table_ref("ITEM"),
                        and([ids("ORDERS", "ITEM"), on_region("ITEM", None)]),
                    ),
                    and([ids("CUSTOMER", "ORDERS"), on_region("ORDERS", None)]),
                ),
                Some(on_region("CUSTOMER", None)),
            ),
        ),
        (
            "no row filter: the request unchanged",
            request(table_ref("ORDERS"), Some(user_filter.clone())),
            vec![None, None, None],
            request(table_ref("ORDERS"), Some(user_filter.clone())),
        ),
    ] {
        let filtered = adapter_request(&under)
            .with_row_filters(filters)
            .expect("an inner or left outer join takes row filters");
        let by_hand = adapter_request(&by_hand);

        assert_eq!(
            filtered.pushdown().from(),
            by_hand.pushdown().from(),
            "{case}"
        );
        assert_eq!(
            filtered.pushdown().filter(),
            by_hand.pushdown().filter(),
            "{case}"
        );
    }
}

#[test]
fn a_row_filter_beside_a_right_or_full_outer_join_is_refused() {
    let text = ExasolType::WIDEST_VARCHAR;
    let tables = [
        virtual_table("CUSTOMER").columns(&[("ID", text)]),
        virtual_table("ORDERS").columns(&[("ID", text)]),
    ];
    for join_type in ["right_outer", "full_outer"] {
        let mut from = inner_join(
            table_ref("CUSTOMER"),
            table_ref("ORDERS"),
            predicate_equal(table_col("CUSTOMER", "ID"), table_col("ORDERS", "ID")),
        );
        from["join_type"] = join_type.into();
        let request = json!({
            "involvedTables": tables.iter().map(|t| t.involved_json()).collect::<Vec<_>>(),
            "pushdownRequest": {
                "type": "select", "from": from, "selectList": [], "selectListDataTypes": [],
            },
        });
        let filter = ast(&is_not_null(col("ID")));

        let message = adapter_request(&request)
            .with_row_filters(vec![None, Some(filter)])
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();

        assert!(
            message.contains("inner and left outer"),
            "{join_type}: {message}"
        );
    }
}
