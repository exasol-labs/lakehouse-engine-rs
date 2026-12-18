use super::*;
use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::pushdown::test_support::{
    adapter_request, ast, col, is_not_null, nullable_field, order_by_element, parse_pushdown,
    table_col, table_ref,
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
        let request = adapter_request(&request).with_row_filters(vec![filter]);
        let table = request.involved_table("ORDERS").expect("an involved table");

        assert_eq!(request.read_columns(table), expected, "{case}");
    }
}
