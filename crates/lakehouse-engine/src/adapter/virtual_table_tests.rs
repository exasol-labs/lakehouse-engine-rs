use super::test_support::virtual_table;
use super::*;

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
