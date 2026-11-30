//! E2E left outer join pushdown: the broadcast of the NULL-padded table and the N-scan, each
//! compared with a native copy. Fail, never skip, without the stack.

use crate::common::e2e_harness::*;
use crate::common::seed::{
    E2E_DIM_TABLE, E2E_EMPTY_DIM_TABLE, E2E_FACT_TABLE, LEFT_JOIN_NAMESPACE, seed_left_join,
};
use crate::common::stack::iceberg_catalog_url;
use crate::fixtures::{stack, vs_table};

use std::sync::OnceLock;

/// Default broadcast threshold: every table of the fixture is broadcast-eligible.
const VS: &str = "LEFT_JOIN_VS";
/// `JOIN_BROADCAST_MAX_BYTES = '1'` keeps every join on the N-scan.
const VS_LOW: &str = "LEFT_JOIN_VS_LOW";
const ORACLE: &str = "LEFT_JOIN_ORACLE";

/// The relation of no rows the adapter renders for a table without data files.
const EMPTY_RELATION: &str = "FROM DUAL WHERE 1=0";

fn setup() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        stack();
        runtime()
            .block_on(seed_left_join(&iceberg_catalog_url(), "s3://warehouse/"))
            .unwrap_or_else(|e| panic!("seed left join: {e:?}"));
        let mut conn = exa_conn();
        create_virtual_schema(&mut conn, &VsProps::new(VS, LEFT_JOIN_NAMESPACE));
        create_virtual_schema(
            &mut conn,
            &VsProps::new(VS_LOW, LEFT_JOIN_NAMESPACE).with_join_broadcast_max_bytes("1"),
        );
        conn.execute(&format!("CREATE SCHEMA IF NOT EXISTS {ORACLE}"));
        for table in [E2E_FACT_TABLE, E2E_DIM_TABLE, E2E_EMPTY_DIM_TABLE] {
            conn.execute(&format!(
                "CREATE OR REPLACE TABLE {} AS SELECT * FROM {}",
                vs_table(ORACLE, table),
                vs_table(VS, table)
            ));
        }
    });
}

/// Orders 1 to 5 match a customer, and orders 6 to 10 match none.
const ORDERS_LEFT_JOIN_CUSTOMER: &str =
    "{T}.FACT_ORDERS o LEFT JOIN {T}.DIM_CUSTOMER c ON o.O_ORDERKEY = c.C_CUSTKEY";

/// A query that names its schema `{T}`, with the path its pushdown takes under the default
/// broadcast threshold and the one it takes when no table is small enough to broadcast.
struct Case {
    query: String,
    broadcast: PathCheck<'static>,
    n_scan: PathCheck<'static>,
}

/// `select` over `from`, a join of `legs` legs that broadcasts one pair as `broadcast`.
fn case(select: &str, from: &str, tail: &str, legs: usize, broadcast: PathCheck<'static>) -> Case {
    Case {
        query: format!("SELECT {select} FROM {from} {tail}"),
        broadcast,
        n_scan: PathCheck::NScan(legs),
    }
}

fn mismatches(cases: &[Case]) -> Vec<String> {
    case_failures(cases, exa_conn, |conn, case| {
        [(VS, case.broadcast), (VS_LOW, case.n_scan)]
            .into_iter()
            .filter_map(|(vs, path)| {
                native_copy_mismatch(conn, vs, ORACLE, &case.query, path, Expect::Rows)
                    .map(|mismatch| format!("[{vs}] {mismatch}"))
            })
            .collect::<Vec<_>>()
    })
}

/// Scenario: A two-leg left outer join broadcasts its null-supplying leg
/// Scenario: Scan executes a left outer join that keeps every fact row
#[test]
fn e2e_left_outer_join_matches_native_on_the_broadcast_and_the_n_scan() {
    setup();
    let two_legs =
        |select: &str, from: &str, tail: &str, broadcast| case(select, from, tail, 2, broadcast);
    let orders_customer = |select: &str, tail: &str, broadcast| {
        two_legs(select, ORDERS_LEFT_JOIN_CUSTOMER, tail, broadcast)
    };
    let rows = PathCheck::JoinRows;
    let cases = [
        orders_customer("o.O_ORDERKEY, c.C_NAME", "", rows),
        // An anti-join: the WHERE must see the NULL-padded rows.
        orders_customer("o.O_ORDERKEY", "WHERE c.C_CUSTKEY IS NULL", rows),
        orders_customer(
            "o.O_ORDERKEY, c.C_NAME",
            "WHERE COALESCE(c.C_NAME, 'none') = 'none'",
            PathCheck::Has(BROADCAST_JOIN),
        ),
        orders_customer(
            "o.O_ORDERKEY, COALESCE(c.C_NAME, 'none')",
            "",
            PathCheck::Has(BROADCAST_JOIN),
        ),
        // Exasol sends a left join whose NULL-padded rows the WHERE rejects as an inner join.
        orders_customer(
            "o.O_ORDERKEY, c.C_NAME",
            "WHERE c.C_NAME = 'customer-02'",
            PathCheck::Has(r#""join_type":"inner""#),
        ),
        orders_customer("o.O_ORDERKEY, c.C_NAME", "WHERE o.O_ORDERKEY > 3", rows),
        orders_customer(
            "o.O_ORDERKEY, c.C_NAME",
            "WHERE o.O_ORDERKEY > 3 AND c.C_CUSTKEY IS NULL",
            rows,
        ),
        // An extra ON condition on the NULL-padded table pads the rows it rejects.
        two_legs(
            "o.O_ORDERKEY, c.C_NAME",
            "{T}.FACT_ORDERS o LEFT JOIN {T}.DIM_CUSTOMER c \
             ON o.O_ORDERKEY = c.C_CUSTKEY AND c.C_NAME <> 'customer-01'",
            "",
            rows,
        ),
        // An extra ON condition on the preserved table filters no row of it.
        two_legs(
            "o.O_ORDERKEY, c.C_NAME",
            "{T}.FACT_ORDERS o LEFT JOIN {T}.DIM_CUSTOMER c \
             ON o.O_ORDERKEY = c.C_CUSTKEY AND o.O_ORDERKEY > 2",
            "",
            rows,
        ),
        orders_customer(
            "COUNT(*), COUNT(c.C_CUSTKEY), SUM(c.C_CUSTKEY)",
            "",
            PathCheck::JoinSplit,
        ),
        orders_customer(
            "c.C_CUSTKEY, COUNT(*)",
            "GROUP BY c.C_CUSTKEY",
            PathCheck::JoinSplit,
        ),
        orders_customer(
            "o.O_ORDERKEY, c.C_CUSTKEY",
            "ORDER BY c.C_CUSTKEY NULLS FIRST, o.O_ORDERKEY LIMIT 7",
            rows,
        ),
        orders_customer(
            "o.O_ORDERKEY, c.C_CUSTKEY",
            "ORDER BY c.C_CUSTKEY DESC NULLS LAST, o.O_ORDERKEY LIMIT 4 OFFSET 2",
            rows,
        ),
        // The small table is preserved, so the larger one is broadcast: customers 1 to 3 match
        // no order.
        two_legs(
            "c.C_CUSTKEY, o.O_ORDERKEY",
            "{T}.DIM_CUSTOMER c LEFT JOIN {T}.FACT_ORDERS o ON c.C_CUSTKEY = o.O_CUSTKEY + 3",
            "",
            rows,
        ),
        two_legs(
            "a.O_ORDERKEY, b.O_ORDERKEY",
            "{T}.FACT_ORDERS a LEFT JOIN {T}.FACT_ORDERS b ON a.O_ORDERKEY = b.O_CUSTKEY",
            "",
            rows,
        ),
    ];

    let failures = mismatches(&cases);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// Scenario: A join tree with an outer join is rendered node by node
/// Scenario: Beside an outer join only a node that joins exactly two legs is broadcast
#[test]
fn e2e_join_tree_with_an_outer_join_matches_native_on_the_broadcast_and_the_n_scan() {
    setup();
    let three_legs = |select: &str, from: &str, tail: &str| {
        case(select, from, tail, 3, PathCheck::Has(BROADCAST_JOIN))
    };
    let cases = [
        // The inner pair is broadcast and the NULL-padded leg keeps its own scan.
        three_legs(
            "o.O_ORDERKEY, c.C_CUSTKEY, o2.O_ORDERKEY",
            "{T}.FACT_ORDERS o JOIN {T}.DIM_CUSTOMER c ON o.O_CUSTKEY = c.C_CUSTKEY \
             LEFT JOIN {T}.FACT_ORDERS o2 ON c.C_CUSTKEY = o2.O_ORDERKEY - 7",
            "",
        ),
        // The left outer pair is broadcast and joined to the third leg.
        three_legs(
            "o.O_ORDERKEY, c.C_CUSTKEY, o2.O_CUSTKEY",
            "{T}.FACT_ORDERS o LEFT JOIN {T}.DIM_CUSTOMER c ON o.O_ORDERKEY = c.C_CUSTKEY \
             JOIN {T}.FACT_ORDERS o2 ON o.O_ORDERKEY = o2.O_ORDERKEY",
            "WHERE c.C_CUSTKEY IS NULL OR o2.O_CUSTKEY > 1",
        ),
        three_legs(
            "o.O_ORDERKEY, c.C_CUSTKEY, o2.O_ORDERKEY",
            "{T}.FACT_ORDERS o LEFT JOIN {T}.DIM_CUSTOMER c ON o.O_ORDERKEY = c.C_CUSTKEY \
             LEFT JOIN {T}.FACT_ORDERS o2 ON c.C_CUSTKEY = o2.O_CUSTKEY",
            "WHERE o2.O_ORDERKEY IS NULL",
        ),
        // An outer ON that reads three legs stays whole on its node.
        three_legs(
            "o.O_ORDERKEY, c.C_CUSTKEY, o2.O_ORDERKEY",
            "{T}.FACT_ORDERS o JOIN {T}.DIM_CUSTOMER c ON o.O_CUSTKEY = c.C_CUSTKEY \
             LEFT JOIN {T}.FACT_ORDERS o2 \
             ON c.C_CUSTKEY = o2.O_CUSTKEY AND o.O_ORDERKEY = o2.O_ORDERKEY + 5",
            "",
        ),
        // The inner condition reads the NULL-padded leg, so it has no place in a join chain.
        three_legs(
            "a.O_ORDERKEY, b.O_ORDERKEY, c.C_CUSTKEY",
            "{T}.FACT_ORDERS a JOIN ({T}.FACT_ORDERS b LEFT JOIN {T}.DIM_CUSTOMER c \
             ON b.O_ORDERKEY = c.C_CUSTKEY) ON a.O_ORDERKEY = COALESCE(c.C_CUSTKEY, b.O_CUSTKEY)",
            "",
        ),
        three_legs(
            "COUNT(*), COUNT(c.C_CUSTKEY), COUNT(o2.O_ORDERKEY)",
            "{T}.FACT_ORDERS o LEFT JOIN {T}.DIM_CUSTOMER c ON o.O_ORDERKEY = c.C_CUSTKEY \
             LEFT JOIN {T}.FACT_ORDERS o2 ON c.C_CUSTKEY = o2.O_CUSTKEY",
            "",
        ),
    ];

    let failures = mismatches(&cases);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// Scenario: An empty null-supplying leg keeps every row of the preserved side
#[test]
fn e2e_left_outer_join_with_an_empty_table_matches_native() {
    setup();
    let padded_empty = "{T}.FACT_ORDERS o LEFT JOIN {T}.NO_CUSTOMER e ON o.O_CUSTKEY = e.C_CUSTKEY";
    // The empty table has nothing to broadcast, so both virtual schemas take the N-scan.
    let over_padded_empty = |select: &str, tail: &str| Case {
        broadcast: PathCheck::NScan(2),
        ..case(select, padded_empty, tail, 2, PathCheck::Unchecked)
    };
    let empty = PathCheck::Has(EMPTY_RELATION);
    let cases = [
        over_padded_empty("o.O_ORDERKEY, e.C_NAME", ""),
        over_padded_empty("o.O_ORDERKEY", "WHERE e.C_CUSTKEY IS NULL"),
        over_padded_empty("COUNT(*), COUNT(e.C_CUSTKEY)", ""),
        // An empty preserved table empties the join.
        Case {
            query: "SELECT e.C_NAME, o.O_ORDERKEY FROM {T}.NO_CUSTOMER e \
                    LEFT JOIN {T}.FACT_ORDERS o ON o.O_CUSTKEY = e.C_CUSTKEY"
                .to_string(),
            broadcast: empty,
            n_scan: empty,
        },
    ];

    let mut failures = mismatches(&cases);
    let mut conn = exa_conn();
    let query = cases[0].query.replace("{T}", VS);
    let plan = crate::fixtures::explain_virtual_pushdown_sql(&mut conn, &query);
    if !plan.contains(EMPTY_RELATION) {
        failures.push(format!(
            "the empty table must be the relation of no rows, not a scan: {plan}"
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// The data files `plan` names: each shard's file lists and a broadcast pair's dimension files.
fn scanned_files(plan: &str) -> usize {
    plan.matches(".parquet").count()
}

/// Scenario: An ON conjunct on the null-supplying leg of a left outer join prunes and filters that leg
#[test]
fn e2e_left_join_on_conjunct_prunes_and_filters_the_right_table() {
    setup();
    // FACT_ORDERS holds orders 1 to 5 in one file and 6 to 10 in the other, so `b.O_ORDERKEY > 5`
    // rules out one of b's two files, written in `ON` or in a subquery.
    let in_on = "{T}.FACT_ORDERS a LEFT JOIN {T}.FACT_ORDERS b \
                 ON a.O_ORDERKEY = b.O_CUSTKEY AND b.O_ORDERKEY > 5";
    let in_subquery = "{T}.FACT_ORDERS a LEFT JOIN \
                       (SELECT * FROM {T}.FACT_ORDERS WHERE O_ORDERKEY > 5) b \
                       ON a.O_ORDERKEY = b.O_CUSTKEY";
    let cases = [in_on, in_subquery].map(|from| {
        case(
            "a.O_ORDERKEY, b.O_ORDERKEY",
            from,
            "",
            2,
            PathCheck::JoinRows,
        )
    });

    let mut failures = mismatches(&cases);
    let mut conn = exa_conn();
    for case in &cases {
        for vs in [VS, VS_LOW] {
            let query = case.query.replace("{T}", vs);
            let plan = crate::fixtures::explain_virtual_pushdown_sql(&mut conn, &query);
            if scanned_files(&plan) != 3 {
                failures.push(format!(
                    "[{vs}] `{query}` must scan both files of a and one file of b: {plan}"
                ));
            }
        }
        // On the N-scan, b's own scan also drops the rows the conjunct rejects.
        let query = case.query.replace("{T}", VS_LOW);
        let plan = crate::fixtures::explain_virtual_pushdown_sql(&mut conn, &query);
        if !plan.contains(r#""filter":"(5 < \"O_ORDERKEY\")""#) {
            failures.push(format!("`{query}` must filter b's scan: {plan}"));
        }
    }
    // A `WITH` clause on the right table is no join request: Exasol sends each table on its own.
    let in_with = format!(
        "WITH b AS (SELECT * FROM {VS}.FACT_ORDERS WHERE O_ORDERKEY > 5) \
         SELECT a.O_ORDERKEY, b.O_ORDERKEY FROM {VS}.FACT_ORDERS a \
         LEFT JOIN b ON a.O_ORDERKEY = b.O_CUSTKEY"
    );
    let requests = crate::fixtures::echoed_pushdown_requests(&mut conn, &in_with);
    if requests.len() != 2 || requests.iter().any(|r| r["from"]["type"] != "table") {
        failures.push(format!(
            "a WITH clause on the right table must arrive as two single-table requests: \
             {requests:?}"
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// Scenario: Adapter advertises inner and left outer equi-join capabilities
#[test]
fn e2e_right_and_full_outer_joins_reach_the_adapter_one_table_at_a_time() {
    setup();
    let mut conn = exa_conn();
    let mut failures = Vec::new();
    for join in ["RIGHT JOIN", "FULL OUTER JOIN"] {
        let query = format!(
            "SELECT c.C_CUSTKEY, o.O_ORDERKEY FROM {{T}}.DIM_CUSTOMER c \
             {join} {{T}}.FACT_ORDERS o ON o.O_ORDERKEY = c.C_CUSTKEY"
        );
        let requests =
            crate::fixtures::echoed_pushdown_requests(&mut conn, &query.replace("{T}", VS));
        if requests.len() != 2 || requests.iter().any(|r| r["from"]["type"] != "table") {
            failures.push(format!(
                "a {join} must arrive as two single-table requests: {requests:?}"
            ));
        }
        failures.extend(native_copy_mismatch(
            &mut conn,
            VS,
            ORACLE,
            &query,
            PathCheck::Unchecked,
            Expect::Rows,
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}
