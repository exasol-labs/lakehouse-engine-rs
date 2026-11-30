use super::*;

// An undeclared result has no type, so the typed pass would not read its empty string as NULL.
// CASE is typed by its own node kind, and the adapter folds a clock into a typed literal.
#[test]
fn every_function_declares_its_result_rule() {
    let undeclared: Vec<&str> = SCALAR_FUNCTIONS
        .iter()
        .filter(|function| function.result == ResultRule::Other)
        .map(|function| function.name)
        .collect();
    assert_eq!(
        undeclared,
        [
            "CASE",
            "CURRENT_DATE",
            "SYSDATE",
            "CURRENT_TIMESTAMP",
            "LOCALTIMESTAMP",
            "SYSTIMESTAMP"
        ]
    );
}
