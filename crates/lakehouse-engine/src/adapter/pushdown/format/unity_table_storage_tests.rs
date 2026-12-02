use std::collections::BTreeMap;

use super::is_catalog_managed;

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
