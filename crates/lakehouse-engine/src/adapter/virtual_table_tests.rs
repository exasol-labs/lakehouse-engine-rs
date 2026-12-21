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

#[test]
fn a_row_filter_compares_numeric_text_boolean_and_datetime_columns_by_source_name_only() {
    use crate::adapter::pushdown::test_support::nullable_field;
    use vs_expression::{Column, OperandKind};

    let text = ExasolType::Varchar {
        size: 100,
        ascii: false,
    };
    let table = virtual_table("ORDERS")
        .column("ID", ExasolType::decimal(18, 0))
        .column("SCORE", ExasolType::DoublePrecision)
        .column("REGION", text)
        .column("ACTIVE", ExasolType::Boolean)
        .column("DAY", ExasolType::Date)
        .column("SEEN", ExasolType::timestamp(6))
        .column(
            "NOTED",
            ExasolType::TimestampWithLocalTimeZone { precision: 3 },
        )
        .declared("PAYLOAD", text, nullable_field("payload", "binary"))
        .refused("GEOM", text, "geospatial")
        .build();

    let kinds: Vec<_> = table
        .filter_columns()
        .into_iter()
        .map(|filter| (filter.name, filter.column, filter.kind))
        .collect();

    let column = |name: &str, kind| (name.to_lowercase(), Column::new(name), kind);
    assert_eq!(
        kinds,
        [
            column("ID", Some(OperandKind::Numeric)),
            column("SCORE", Some(OperandKind::Numeric)),
            column("REGION", Some(OperandKind::String)),
            column("ACTIVE", Some(OperandKind::Boolean)),
            column("DAY", Some(OperandKind::Datetime)),
            column("SEEN", Some(OperandKind::Datetime)),
            column("NOTED", None),
            column("PAYLOAD", None),
            column("GEOM", None),
        ]
    );
}
