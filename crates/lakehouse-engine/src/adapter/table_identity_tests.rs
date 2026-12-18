use super::*;
use crate::adapter::pushdown::test_support::{assert_mentions, user_message};

/// The note of an Iceberg table, as a test encodes one.
pub(crate) fn iceberg_note(ident: &CatalogTableIdent) -> String {
    encode_identifier_note(CatalogKind::IcebergRest, TableFormat::Iceberg, ident)
}

fn table_with_note(table: &str, note: Json) -> InvolvedTable {
    involving(json!({"name": table, "adapterNotes": note}))
}

/// The involved table `table` of a request, as the request reader reads it.
fn involving(table: Json) -> InvolvedTable {
    let request = json!({
        "involvedTables": [table],
        "pushdownRequest": {"selectListDataTypes": []},
    });
    vs_expression::parse_request(&request)
        .expect("the involved table parses")
        .involved_tables
        .remove(0)
}

#[test]
fn the_encoded_note_round_trips_through_the_reader() {
    let ident = CatalogTableIdent {
        namespace: vec!["prod".into(), "finance".into()],
        name: "Straße".into(),
    };
    let table = table_with_note("STRASSE", Json::String(iceberg_note(&ident)));
    assert_eq!(read_identifier(&table).unwrap().name, "prod.finance.Straße");
}

/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table
#[test]
fn a_missing_or_unreadable_note_fails_naming_the_table_and_refresh() {
    let unreadable = [
        involving(json!({"name": "ORDERS"})),
        table_with_note("ORDERS", Json::Null),
        table_with_note("ORDERS", json!("")),
        table_with_note("ORDERS", json!("not json")),
        table_with_note("ORDERS", json!("null")),
        table_with_note("ORDERS", json!("[\"a.b\"]")),
        table_with_note("ORDERS", json!("\"a.b\"")),
        table_with_note("ORDERS", json!("{}")),
        table_with_note("ORDERS", json!("{\"name\": 7}")),
    ];
    for table in unreadable {
        let message = user_message(read_identifier(&table).unwrap_err());
        assert_mentions(&message, &["ORDERS", "ALTER VIRTUAL SCHEMA ... REFRESH"]);
    }
}

/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table
#[test]
fn members_other_than_name_are_ignored() {
    let note = json!({"name": "lh.orders", "stamp": "1", "nested": {"name": "other"}});
    let table = table_with_note("ORDERS", Json::String(note.to_string()));
    assert_eq!(
        read_identifier(&table).unwrap(),
        TableIdentifier::iceberg("lh.orders")
    );
}

/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table
#[test]
fn a_note_format_other_than_iceberg_loads_a_generic_table() {
    for (note, generic) in [
        (json!({"name": "ns.sales", "format": "delta"}), Some(true)),
        (
            json!({"name": "ns.sales", "format": "ICEBERG"}),
            Some(false),
        ),
        (json!({"name": "ns.sales", "format": null}), None),
    ] {
        let table = table_with_note("SALES", Json::String(note.to_string()));
        let read = read_identifier(&table).ok();
        assert_eq!(read.map(|table| table.generic), generic, "{note}");
    }
}
