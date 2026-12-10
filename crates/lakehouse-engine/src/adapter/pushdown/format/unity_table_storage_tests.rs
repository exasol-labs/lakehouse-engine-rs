use std::collections::BTreeMap;

use super::*;
use crate::scan::spec::LogicalField;

#[test]
fn only_a_catalog_managed_feature_key_marks_a_table_catalog_managed() {
    let cases = [
        ("delta.feature.catalogManaged", true),
        ("delta.feature.catalogOwned-preview", true),
        ("delta.feature.deletionVectors", false),
        ("delta.columnMapping.mode", false),
    ];
    for (key, expected) in cases {
        let properties = BTreeMap::from([(key.to_string(), "supported".to_string())]);
        assert_eq!(is_catalog_managed(&properties), expected, "{key}");
    }
}

fn field(name: &str) -> LogicalField {
    LogicalField {
        field_id: None,
        name: name.to_string(),
        arrow_type: "int64".to_string(),
        nullable: true,
        initial_default: None,
        nested: None,
        physical_name: None,
        constant: None,
    }
}

/// Scenario: A Unity Catalog table answers from its table properties
#[test]
fn property_counts_answer_each_column_named_by_a_distinct_count_property() {
    let properties: BTreeMap<String, String> = [
        ("spark.sql.statistics.colStats.k.distinctCount", "12"),
        ("spark.sql.statistics.colStats.k.nullCount", "0"),
        ("spark.sql.statistics.colStats.a.b.distinctCount", "3"),
        ("spark.sql.statistics.colStats.neg.distinctCount", "-1"),
        ("spark.sql.statistics.colStats.text.distinctCount", "many"),
        ("delta.columnMapping.mode", "name"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    let columns = ["k", "a.b", "neg", "text", "K", "absent"].map(field);
    let asked: Vec<&LogicalField> = columns.iter().collect();
    assert_eq!(
        PropertyDistinctCounts::of(&properties).answer(&asked),
        vec![Some(12), Some(3), None, None, None, None]
    );
}
