use super::*;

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
