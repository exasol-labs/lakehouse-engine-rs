//! The OPA fixture tables through the engine. Their virtual schema's CONNECTION has no permission
//! check, so a query reads the seeded rows whatever the OPA policy decides for it.

use serde_json::Value;

use super::setup;
use crate::common::e2e_harness::exa_conn;
use crate::common::lakekeeper_authz::ensure_authz_fixture;
use crate::common::opa_fixture::{
    OPA_ALLOWED, OPA_COLUMNS, OPA_DENIED, OPA_DENIED_COLUMN, VS_OPA, ensure_opa_virtual_schema,
    opa_rows,
};

/// The seeded rows of `columns`, column by column, in id order.
fn seeded(columns: &[&str]) -> Vec<Vec<Value>> {
    columns
        .iter()
        .map(|c| {
            let i = OPA_COLUMNS
                .iter()
                .position(|o| o == c)
                .expect("a fixture column");
            opa_rows().into_iter().map(|row| row[i].clone()).collect()
        })
        .collect()
}

struct Case {
    table: &'static str,
    columns: &'static [&'static str],
    /// The analyst's decision from the OPA policy, which this CONNECTION does not consult.
    policy_allows: bool,
}

#[test]
fn opa_fixture_tables_read_in_full_without_a_permission_check() {
    setup();
    ensure_authz_fixture();
    ensure_opa_virtual_schema();
    let cases = [
        Case {
            table: OPA_ALLOWED,
            columns: &OPA_COLUMNS,
            policy_allows: true,
        },
        Case {
            table: OPA_DENIED,
            columns: &OPA_COLUMNS,
            policy_allows: false,
        },
        Case {
            table: OPA_DENIED_COLUMN,
            columns: &["id", "name", "amount"],
            policy_allows: true,
        },
        Case {
            table: OPA_DENIED_COLUMN,
            columns: &["id", "secret"],
            policy_allows: false,
        },
    ];

    let mut conn = exa_conn();
    for case in cases {
        let sql = format!(
            "SELECT {} FROM {VS_OPA}.{} ORDER BY id",
            case.columns.join(", "),
            case.table.to_uppercase()
        );
        assert_eq!(
            conn.query_columns(&sql),
            seeded(case.columns),
            "{sql} (the policy {} it)",
            if case.policy_allows {
                "allows"
            } else {
                "denies"
            }
        );
    }
}
