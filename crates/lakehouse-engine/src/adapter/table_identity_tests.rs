use super::*;
use crate::adapter::pushdown::test_support::{assert_mentions, user_message};

impl TableIdentifier {
    /// An Iceberg table's identifier, as a test names one.
    pub(crate) fn iceberg(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            generic: false,
        }
    }
}

fn request_with_note(table: &str, note: Json) -> AdapterRequest {
    involving(json!([{"name": table, "adapterNotes": note}]))
}

/// A request whose involved tables are `tables`.
fn involving(tables: Json) -> AdapterRequest {
    AdapterRequest::parse(&json!({
        "involvedTables": tables,
        "pushdownRequest": {"selectListDataTypes": []},
    }))
    .expect("the involved tables parse")
}

#[test]
fn the_encoded_note_round_trips_through_the_reader() {
    let ident = CatalogTableIdent {
        namespace: vec!["prod".into(), "finance".into()],
        name: "Straße".into(),
    };
    let request = request_with_note("STRASSE", Json::String(encode_identifier_note(&ident)));
    assert_eq!(
        read_identifier(&request, "STRASSE").unwrap().name,
        "prod.finance.Straße"
    );
}

/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table
#[test]
fn a_missing_or_unreadable_note_fails_naming_the_table_and_refresh() {
    let unreadable = [
        involving(json!([{"name": "ORDERS"}])),
        request_with_note("ORDERS", Json::Null),
        request_with_note("ORDERS", json!("")),
        request_with_note("ORDERS", json!("not json")),
        request_with_note("ORDERS", json!("null")),
        request_with_note("ORDERS", json!("[\"a.b\"]")),
        request_with_note("ORDERS", json!("\"a.b\"")),
        request_with_note("ORDERS", json!("{}")),
        request_with_note("ORDERS", json!("{\"name\": 7}")),
    ];
    for request in unreadable {
        let message = user_message(read_identifier(&request, "ORDERS").unwrap_err());
        assert_mentions(&message, &["ORDERS", "ALTER VIRTUAL SCHEMA ... REFRESH"]);
    }
}

/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table
#[test]
fn members_other_than_name_are_ignored() {
    let note = json!({"name": "lh.orders", "stamp": "1", "nested": {"name": "other"}});
    let request = request_with_note("ORDERS", Json::String(note.to_string()));
    assert_eq!(
        read_identifier(&request, "ORDERS").unwrap(),
        TableIdentifier::iceberg("lh.orders")
    );
}

#[test]
fn the_entry_is_chosen_by_name_not_by_position() {
    let request = involving(json!([
        {"name": "CUSTOMER", "adapterNotes": "{\"name\": \"lh.customer\"}"},
        {"name": "ORDERS", "adapterNotes": "{\"name\": \"lh.orders\"}"},
    ]));
    assert_eq!(
        read_identifier(&request, "ORDERS").unwrap(),
        TableIdentifier::iceberg("lh.orders")
    );
    assert_eq!(
        read_identifier(&request, "CUSTOMER").unwrap(),
        TableIdentifier::iceberg("lh.customer")
    );
}

/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table
#[test]
fn a_note_format_other_than_iceberg_loads_a_generic_table() {
    let ident = CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: "sales".into(),
    };
    assert_eq!(
        encode_generic_identifier_note(&ident, GenericFormat::Delta),
        r#"{"format":"delta","name":"ns.sales"}"#
    );
    assert_eq!(encode_identifier_note(&ident), r#"{"name":"ns.sales"}"#);
    for (note, generic) in [
        (json!({"name": "ns.sales", "format": "delta"}), true),
        (json!({"name": "ns.sales", "format": "parquet"}), true),
        (json!({"name": "ns.sales", "format": "lance"}), true),
        (json!({"name": "ns.sales", "format": "ICEBERG"}), false),
        (json!({"name": "ns.sales"}), false),
    ] {
        let request = request_with_note("SALES", Json::String(note.to_string()));
        let read = read_identifier(&request, "SALES").unwrap();
        assert_eq!(
            read,
            TableIdentifier {
                name: "ns.sales".into(),
                generic,
            },
            "{note}"
        );
        let expected = if generic {
            CheckedTable::Generic("ns.sales")
        } else {
            CheckedTable::Iceberg("ns.sales")
        };
        assert_eq!(read.checked(), expected);
    }

    for malformed in [
        json!({"name": "ns.sales", "format": 1}),
        json!({"name": "ns.sales", "format": null}),
    ] {
        let request = request_with_note("SALES", Json::String(malformed.to_string()));
        let message = user_message(read_identifier(&request, "SALES").unwrap_err());
        assert_mentions(&message, &["SALES", "ALTER VIRTUAL SCHEMA ... REFRESH"]);
    }
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[test]
fn a_catalog_format_is_admitted_without_regard_to_case() {
    for (format, expected) in [
        ("delta", Some(GenericFormat::Delta)),
        ("Delta", Some(GenericFormat::Delta)),
        ("PARQUET", Some(GenericFormat::Parquet)),
        ("lance", None),
        ("", None),
    ] {
        assert_eq!(GenericFormat::of_catalog(format), expected, "{format}");
    }
}
