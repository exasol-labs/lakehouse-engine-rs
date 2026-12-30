//! Long chains and deep nesting (#784): each query must return what it returns over a native
//! copy, computing the expression in the scan within the nesting cap and in Exasol past it.

use crate::common::e2e_harness::PathCheck::{Has, Lacks};
use crate::common::e2e_harness::*;
use crate::common::exasol_ws::ExaConn;
use crate::common::seed::{E2E_FACT_TABLE, E2E_NAMESPACE, E2E_TABLE};
use crate::fixtures::{events_table, lakehouse_vs, vs_table};
use std::sync::OnceLock;

/// About the deepest `+` or `||` chain the adapter's 4,096 JSON levels admit: two per operator.
const DEEPEST_CHAIN_TERMS: usize = 2_000;
/// A virtual schema that scans each shard on one thread, so the whole scan runs on its own stack.
const CURRENT_THREAD_VS: &str = "NESTING_CURRENT_THREAD_VS";
/// A virtual schema that scans one shard's files on several worker partitions.
const PARTITIONS_VS: &str = "NESTING_PARTITIONS_VS";
const GROUP_KEYS: &str = r#""group_keys":"#;

/// `term` repeated `terms` times, joined by `operator`.
fn chain(term: &str, operator: &str, terms: usize) -> String {
    vec![term; terms].join(&format!(" {operator} "))
}

/// `function` applied `depth` times around `leaf`, each call closing with `tail`.
fn nested(function: &str, depth: usize, leaf: &str, tail: &str) -> String {
    format!(
        "{}{leaf}{}",
        format!("{function}(").repeat(depth),
        format!("{tail})").repeat(depth)
    )
}

fn scan_vs(props: VsProps<'_>, properties: &[(&'static str, &'static str)]) {
    let props = properties.iter().fold(props, |props, (property, value)| {
        props.with_property(property, value)
    });
    create_virtual_schema(&mut exa_conn(), &props);
}

fn threading_vss() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        lakehouse_vs();
        scan_vs(
            VsProps::new(CURRENT_THREAD_VS, E2E_NAMESPACE),
            &[
                ("DATAFUSION_THREADING_MODE", "FIXED"),
                ("DATAFUSION_THREADS_PER_UDF", "1"),
                ("DATAFUSION_TARGET_PARTITIONS", "1"),
            ],
        );
        scan_vs(
            VsProps::new(PARTITIONS_VS, E2E_NAMESPACE).with_parallelism_factor(1),
            &[
                ("DATAFUSION_THREADING_MODE", "FIXED"),
                ("DATAFUSION_THREADS_PER_UDF", "4"),
                ("DATAFUSION_TARGET_PARTITIONS", "4"),
            ],
        );
    });
}

/// Each `(query, path)` names its table `{T}`, must return the native copy's rows over `table`,
/// and must take `path`.
#[track_caller]
fn assert_match_native(table: &str, cases: &[(String, PathCheck<'_>)]) {
    let failures = case_failures(cases, exa_conn, |conn, (query, path)| {
        native_copy_mismatch(conn, table, NATIVE_COPY, query, *path, Expect::Rows)
    });
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

fn events_copy() -> ExaConn {
    lakehouse_vs();
    let mut conn = exa_conn();
    create_native_copy(&mut conn, &events_table(), "NAME, SCORE");
    conn
}

/// Scenario: A long operator chain computes in the scan
#[test]
fn long_operator_chains_compute_in_the_scan() {
    threading_vss();
    let mut conn = events_copy();
    // The issue's failing queries, then one long case per behavior.
    let names = chain("NAME", "||", 25);
    let ids = chain("ID", "+", 50);
    let mut cases = vec![
        (format!("SELECT ID, {names} FROM {{T}}"), Has(SCAN_ITEM)),
        (
            format!("SELECT ID FROM {{T}} WHERE {names} IS NOT NULL"),
            Has(SCAN_FILTER),
        ),
        (format!("SELECT ID, {ids} FROM {{T}}"), Has(SCAN_ITEM)),
        (format!("SELECT SUM({ids}) FROM {{T}}"), Has(PARTIAL)),
        (
            format!("SELECT ID, {} FROM {{T}}", chain("ID", "-", 1_000)),
            Has(SCAN_ITEM),
        ),
    ];
    // A DOUBLE chain evaluates nested at run time; the scan folds an exact one into one call.
    let deepest = chain("SCORE", "+", DEEPEST_CHAIN_TERMS);
    cases.push((format!("SELECT ID, {deepest} FROM {{T}}"), Has(SCAN_ITEM)));
    cases.push((
        format!(
            "SELECT SUM({}) FROM {{T}}",
            chain("ID", "+", DEEPEST_CHAIN_TERMS)
        ),
        Has(PARTIAL),
    ));
    cases.push((
        format!(
            "SELECT ID, {} FROM {{T}}",
            chain("NAME", "||", DEEPEST_CHAIN_TERMS)
        ),
        Has(SCAN_ITEM),
    ));
    let products = (0..1_000).map(|i| if i % 2 == 0 { "1.001" } else { "0.999" });
    cases.push((
        format!(
            "SELECT ID, ROUND(SCORE * {}, 6) FROM {{T}}",
            products.collect::<Vec<_>>().join(" * ")
        ),
        Has(SCAN_ITEM),
    ));
    // A right operand keeps its grouping, so neither regroups.
    cases.push((
        "SELECT ID, SCORE - (ID - 3) FROM {T}".into(),
        Has(SCAN_ITEM),
    ));
    cases.push((
        "SELECT ID, (SCORE - ID) - 3 FROM {T}".into(),
        Has(SCAN_ITEM),
    ));
    let unequal = (1..=1_000).map(|k| format!("ID <> -{k}"));
    let equal = (1..=1_000).map(|k| format!("ID = {k}"));
    cases.push((
        format!(
            "SELECT ID FROM {{T}} WHERE {}",
            unequal.collect::<Vec<_>>().join(" AND ")
        ),
        Has(SCAN_FILTER),
    ));
    cases.push((
        format!(
            "SELECT ID FROM {{T}} WHERE {}",
            equal.collect::<Vec<_>>().join(" OR ")
        ),
        Has(SCAN_FILTER),
    ));
    assert_match_native(&events_table(), &cases);

    let deepest_item = [(format!("SELECT ID, {deepest} FROM {{T}}"), Has(SCAN_ITEM))];
    assert_match_native(&vs_table(CURRENT_THREAD_VS, E2E_TABLE), &deepest_item);

    create_full_native_copy(&mut conn, &vs_table(PARTITIONS_VS, E2E_FACT_TABLE));
    let orders = chain("CAST(O_ORDERKEY AS DOUBLE)", "+", DEEPEST_CHAIN_TERMS);
    assert_match_native(
        &vs_table(PARTITIONS_VS, E2E_FACT_TABLE),
        &[(
            format!("SELECT O_ORDERKEY, {orders} FROM {{T}}"),
            Has(SCAN_ITEM),
        )],
    );
}

/// Scenario: Nested functions within the nesting cap compute in the scan
#[test]
fn nested_text_functions_group_in_the_scan() {
    events_copy();
    let lowered = nested("LOWER", 30, "NAME", "");
    assert_match_native(
        &events_table(),
        &[(
            format!("SELECT {lowered}, COUNT(*) FROM {{T}} GROUP BY {lowered}"),
            Has(GROUP_KEYS),
        )],
    );
}

/// Scenario: An expression nested past the nesting cap runs in Exasol
#[test]
fn an_expression_past_the_nesting_cap_runs_in_exasol() {
    let mut conn = events_copy();
    let deep = nested("ABS", 150, "ID", "");
    let filtered = format!("SELECT ID FROM {{T}} WHERE {deep} > 3 AND ID < 15");
    assert_match_native(
        &events_table(),
        &[
            (format!("SELECT ID, {deep} FROM {{T}}"), Lacks("abs(")),
            (filtered.clone(), Lacks("abs(")),
            (format!("SELECT SUM({deep}) FROM {{T}}"), Lacks("abs(")),
            (
                format!("SELECT {deep}, COUNT(*) FROM {{T}} GROUP BY {deep}"),
                Lacks("abs("),
            ),
        ],
    );
    let plan = isolated_pushdown_statement(&mut conn, &filtered.replace("{T}", &events_table()));
    assert!(
        plan.contains(r#""filter":"(\"ID\" < 15)""#) && plan.contains("ABS("),
        "the scan keeps `ID < 15` and the wrapper's WHERE computes ABS: {plan}"
    );
}

/// Scenario: An expression whose scan SQL outgrows the size budget runs in Exasol
/// Scenario: A filter past the size budget runs whole in Exasol
#[test]
fn an_expression_past_the_size_budget_runs_in_exasol() {
    events_copy();
    let greatest = nested("GREATEST", 40, "ID", ", 1");
    let listed = (2..1_102)
        .map(|k| k.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    assert_match_native(
        &events_table(),
        &[
            (
                format!("SELECT ID, {greatest} FROM {{T}}"),
                Lacks(SCAN_ITEM),
            ),
            // A list written as is fits the budget, so the guard stays beside the division.
            (
                format!("SELECT ID FROM {{T}} WHERE ID IN ({listed}) AND 1 / (ID - 1) > 0"),
                Has(SCAN_FILTER),
            ),
            // A guard past the budget keeps the division beside it in Exasol.
            (
                format!("SELECT ID FROM {{T}} WHERE {greatest} <> 1 AND 1 / (ID - 1) > 0"),
                Lacks(SCAN_FILTER),
            ),
        ],
    );
}
