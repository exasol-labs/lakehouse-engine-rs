//! One query through Trino with OPA access control and through the engine, over the same
//! Lakekeeper warehouse. Each case pins today's difference list, and the issue named with a
//! pinned difference is the one that removes it.

use serde_json::Value;

use super::setup;
use crate::common::differential::{Column, Decision, Difference, Order, Outcome, compare};
use crate::common::e2e_harness::exa_conn;
use crate::common::lakekeeper_authz::{ANALYST, ensure_authz_fixture, jwt_claims, whoami_id};
use crate::common::opa_fixture::{
    OPA_ALLOWED, OPA_COLUMNS, OPA_DENIED, OPA_DENIED_COLUMN, OPA_NAMESPACE, TRINO_CATALOG, VS_OPA,
    ensure_opa_virtual_schema, opa_rows,
};
use crate::common::trino::{self, wait_for_opa, wait_for_trino};

fn opa_setup() {
    wait_for_trino();
    wait_for_opa();
    setup();
    ensure_authz_fixture();
    ensure_opa_virtual_schema();
}

/// The fixture rows, projected onto `columns`, in Trino's JSON and in id order.
fn seeded(columns: &[&str]) -> Vec<Vec<Value>> {
    let positions: Vec<usize> = columns
        .iter()
        .map(|c| {
            OPA_COLUMNS
                .iter()
                .position(|o| o == c)
                .expect("a fixture column")
        })
        .collect();
    opa_rows()
        .into_iter()
        .map(|row| positions.iter().map(|&i| row[i].clone()).collect())
        .collect()
}

/// Until the engine has a permission mode for OPA, any engine error is unexpected.
fn engine_query(sql: &str) -> Outcome {
    let mut conn = exa_conn();
    let response = conn.try_execute(sql);
    conn.assert_ok(&response, sql);
    let result_set = &response["responseData"]["results"][0]["resultSet"];
    let columns = result_set["columns"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|c| Column {
            name: c["name"].as_str().unwrap_or_default().to_string(),
            type_name: exasol_type(&c["dataType"]),
        })
        .collect();
    let by_column = conn.fetch_result_columns(result_set);
    let row_count = by_column.first().map_or(0, Vec::len);
    let rows = (0..row_count)
        .map(|r| by_column.iter().map(|column| column[r].clone()).collect())
        .collect();
    Outcome::Allowed { columns, rows }
}

fn exasol_type(data_type: &Value) -> String {
    let name = data_type["type"].as_str().unwrap_or_default();
    match name {
        "DECIMAL" => format!("DECIMAL({},{})", data_type["precision"], data_type["scale"]),
        "VARCHAR" => format!("VARCHAR({})", data_type["size"]),
        other => other.to_string(),
    }
}

struct Case {
    name: &'static str,
    /// `{table}` renders once per engine.
    sql: &'static str,
    table: &'static str,
    order: Order,
    /// `None`: Trino refuses.
    trino_rows: Option<Vec<Vec<Value>>>,
    differences: Vec<Difference>,
    pinned_until: Option<&'static str>,
}

fn engine_allows_what_trino_refuses() -> Vec<Difference> {
    vec![Difference::Decision {
        trino: Decision::Refused,
        engine: Decision::Allowed,
    }]
}

fn assert_trino_outcome(case: &Case, outcome: &Outcome) {
    match (&case.trino_rows, outcome) {
        (None, Outcome::Refused(_)) => {}
        (Some(expected), Outcome::Allowed { rows, .. }) => {
            let (mut expected, mut rows) = (expected.clone(), rows.clone());
            if case.order == Order::Unordered {
                let key = |row: &Vec<Value>| Value::Array(row.clone()).to_string();
                expected.sort_by_key(key);
                rows.sort_by_key(key);
            }
            assert_eq!(
                rows, expected,
                "{}: Trino rows against the seeded rows",
                case.name
            );
        }
        (expected, outcome) => panic!(
            "{}: Trino must {}, got {outcome:?}",
            case.name,
            if expected.is_some() {
                "allow"
            } else {
                "refuse"
            }
        ),
    }
}

/// Trino's user is the analyst token's `sub`, which the bridge maps to `oidc~<sub>`.
#[test]
fn trino_user_is_the_analysts_lakekeeper_principal() {
    opa_setup();
    let sub = jwt_claims(&ANALYST.token())["sub"]
        .as_str()
        .expect("the analyst token carries a sub")
        .to_string();

    assert_eq!(whoami_id(&ANALYST), format!("oidc~{sub}"));
    let Outcome::Allowed { rows, .. } = trino::query(&ANALYST, "SELECT current_user") else {
        panic!("Trino must allow SELECT current_user");
    };
    assert_eq!(rows, vec![vec![Value::String(sub)]]);
}

#[test]
fn opa_fixtures_through_trino_and_the_engine() {
    opa_setup();
    let cases = [
        Case {
            name: "allowed",
            sql: "SELECT id, name, amount, secret FROM {table}",
            table: OPA_ALLOWED,
            order: Order::Unordered,
            trino_rows: Some(seeded(&OPA_COLUMNS)),
            differences: vec![],
            pinned_until: None,
        },
        Case {
            name: "allowed_ordered",
            sql: "SELECT id, name FROM {table} ORDER BY id DESC",
            table: OPA_ALLOWED,
            order: Order::Ordered,
            trino_rows: Some(seeded(&["id", "name"]).into_iter().rev().collect()),
            differences: vec![],
            pinned_until: None,
        },
        Case {
            name: "denied",
            sql: "SELECT id, name, amount, secret FROM {table}",
            table: OPA_DENIED,
            order: Order::Unordered,
            trino_rows: None,
            differences: engine_allows_what_trino_refuses(),
            pinned_until: Some("#750"),
        },
        Case {
            name: "denied_column_without_secret",
            sql: "SELECT id, name, amount FROM {table}",
            table: OPA_DENIED_COLUMN,
            order: Order::Unordered,
            trino_rows: Some(seeded(&["id", "name", "amount"])),
            differences: vec![],
            pinned_until: None,
        },
        Case {
            name: "denied_column_with_secret",
            sql: "SELECT id, secret FROM {table}",
            table: OPA_DENIED_COLUMN,
            order: Order::Unordered,
            trino_rows: None,
            differences: engine_allows_what_trino_refuses(),
            pinned_until: Some("#750"),
        },
    ];

    for case in cases {
        assert_eq!(
            case.order == Order::Ordered,
            case.sql.to_uppercase().contains("ORDER BY"),
            "{}: the order flag must match the query's ORDER BY",
            case.name
        );
        let trino_sql = case.sql.replace(
            "{table}",
            &format!("{TRINO_CATALOG}.{OPA_NAMESPACE}.{}", case.table),
        );
        let engine_sql = case.sql.replace(
            "{table}",
            &format!("{VS_OPA}.{}", case.table.to_uppercase()),
        );

        let trino = trino::query(&ANALYST, &trino_sql);
        assert_trino_outcome(&case, &trino);
        let engine = engine_query(&engine_sql);
        assert_eq!(
            compare(&trino, &engine, case.order),
            case.differences,
            "{} (pinned until {:?})",
            case.name,
            case.pinned_until
        );
    }
}
