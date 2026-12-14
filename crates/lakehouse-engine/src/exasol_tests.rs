use super::*;

#[test]
fn group_count_scales_with_nodes_and_caps_at_300() {
    assert_eq!(group_count(10, 50, usize::MAX), 300);
    assert_eq!(group_count(1, 300, usize::MAX), 300);
    assert_eq!(group_count(1, 301, usize::MAX), 300);
    assert_eq!(group_count(3, 4, usize::MAX), 12);
    assert_eq!(group_count(usize::MAX, 2, usize::MAX), 300);
}

/// Scenario: Fewer files than G produces one shard per file with no empty shards
#[test]
fn group_count_clamps_to_the_upper_bound_and_to_at_least_one() {
    assert_eq!(group_count(10, 8, 3), 3);
    assert_eq!(group_count(4, 8, 5), 5);
    assert_eq!(group_count(0, 4, 10), 1);
    assert_eq!(group_count(4, 0, 10), 1);
    assert_eq!(group_count(4, 4, 0), 1);
}

#[test]
fn quoting_doubles_the_embedded_quote() {
    assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    assert_eq!(sql_string_literal("it's"), "'it''s'");
}

#[test]
fn connection_name_must_be_non_empty() {
    assert_eq!(catalog_connection_name(Some("C")), Some("C"));
    assert_eq!(catalog_connection_name(Some("")), None);
    assert_eq!(catalog_connection_name(None), None);
}

#[test]
fn booleans_ignore_letter_case() {
    assert_eq!(parse_boolean("True"), Some(true));
    assert_eq!(parse_boolean("fALSE"), Some(false));
    assert_eq!(parse_boolean("yes"), None);
}

#[test]
fn whole_numbers_take_digits_within_the_range_only() {
    assert_eq!(parse_whole_number::<NonZeroU8>("4").map(|n| n.get()), Ok(4));
    for bad in ["0", "-1", "+3", " 3", "1.5", "", "256", "four"] {
        assert!(parse_whole_number::<NonZeroU8>(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn a_tie_between_two_names_suggests_the_alphabetically_first() {
    assert_eq!(nearest_name("CBB", &["BBB", "ABB"]), Some("ABB"));
    assert_eq!(nearest_name("CBB", &["ABB", "BBB"]), Some("ABB"));
}

#[test]
fn a_closer_name_wins_over_an_alphabetically_earlier_one() {
    assert_eq!(nearest_name("BBBB", &["BBBA", "ABBX"]), Some("BBBA"));
}

#[test]
fn the_suggestion_compares_without_regard_to_case() {
    assert_eq!(nearest_name("namespace", &["NAMESPACE"]), Some("NAMESPACE"));
}
