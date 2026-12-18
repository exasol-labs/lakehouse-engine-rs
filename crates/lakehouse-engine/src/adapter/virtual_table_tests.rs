use super::test_support::{read_involved, virtual_table};
use super::*;
use crate::adapter::pushdown::test_support::{assert_mentions, user_message};

#[test]
fn a_table_reads_its_identifier_and_each_column_in_column_order() {
    let table = virtual_table("ORDERS")
        .identifier("sales.eu.Orders")
        .column("ID", ExasolType::decimal(20, 0))
        .partition("YEAR", ExasolType::decimal(4, 0), 0)
        .build();

    assert_eq!(table.name, "ORDERS");
    assert_eq!(table.source, TableIdentifier::iceberg("sales.eu.Orders"));
    let columns: Vec<(&str, ExasolType, Option<usize>)> = table
        .columns
        .iter()
        .map(|column| {
            (
                column.name.as_str(),
                column.exa_type,
                column.source.partition,
            )
        })
        .collect();
    assert_eq!(
        columns,
        [
            ("ID", ExasolType::decimal(20, 0), None),
            ("YEAR", ExasolType::decimal(4, 0), Some(0)),
        ]
    );
}

#[test]
fn an_unreadable_note_or_an_unscannable_declaration_fails_the_read() {
    let orders = virtual_table("ORDERS").column("ID", ExasolType::decimal(20, 0));
    let mut no_identifier = orders.involved_json();
    no_identifier
        .as_object_mut()
        .unwrap()
        .remove("adapterNotes");
    let mut no_column_note = orders.involved_json();
    no_column_note["columns"][0]
        .as_object_mut()
        .unwrap()
        .remove("adapterNotes");
    let every_column_refused = virtual_table("ORDERS")
        .refused("SHAPE", ExasolType::WIDEST_VARCHAR, "geometry is not read")
        .involved_json();

    for (involved, expected) in [
        (no_identifier, vec!["ORDERS", "identifier note"]),
        (
            no_column_note,
            vec!["ORDERS", "ID", "missing or unreadable"],
        ),
        (
            every_column_refused,
            vec!["ORDERS", "every column is refused", "geometry is not read"],
        ),
    ] {
        let message = user_message(read_involved(involved).expect_err("the read must fail"));
        assert_mentions(&message, &expected);
    }
}

#[test]
fn a_column_is_found_by_its_upper_cased_exasol_name_only() {
    let table = virtual_table("ORDERS")
        .column("ID", ExasolType::decimal(20, 0))
        .build();

    assert_eq!(
        table.column("ID").map(|column| column.name.as_str()),
        Some("ID")
    );
    assert!(table.column("id").is_none());
    assert!(table.column("AMOUNT").is_none());
}
