//! The distinct-value counts a join request collects per leg, read from the adapter's debug log
//! during `EXPLAIN VIRTUAL`.

use std::sync::{Arc, OnceLock};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use crate::common::e2e_harness::{
    SCHEMA_NAME, VsProps, create_virtual_schema, create_virtual_schema_with_password, exa_conn,
    explain_virtual_sql, has_broadcast_join_block, runtime,
};
use crate::common::raw_parquet::write_parquet_fixture;
use crate::common::script_output::{ScriptOutput, create_debug_adapter_schema};
use crate::common::seed::build_seed_catalog;
use crate::common::stack::{
    CatalogConnectionPassword, ICEBERG_REST_VIA_PROXY, count_proxy_requests, iceberg_catalog_url,
    local_stack_connection_password,
};
use crate::common::table_statistics_fixtures::{
    DIM_K_NDV, DIM_NAME_NDV, DIM_TABLE, FACT_K_NDV, FACT_TABLE, NAMESPACE, NONE_TABLE,
};
use crate::fixtures::{proxy_virtual_schemas, stack, vs_table};

const DEBUG_ADAPTER_SCHEMA: &str = "LHVS_STATS_ADAPTER";
const STATS_VS: &str = "LHVS_STATS";
const STATS_DEFAULT_VS: &str = "LHVS_STATS_DEFAULT";
const STATS_PROXY_VS: &str = "LHVS_STATS_PROXY";
const STATS_DIRECT_VS: &str = "LHVS_STATS_DIRECT";
const STATS_DIRECT_BASE: &str = "s3://warehouse/join_stats_direct/";
const MARKER: &str = "LHJOINSTATS";
/// The relation the empty result of a join renders.
const EMPTY_RELATION: &str = "FROM DUAL WHERE 1=0";

/// The fixture namespace behind a debug-level adapter, and the same namespace behind the
/// default-level one.
fn stats_vs() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        stack();
        let mut conn = exa_conn();
        create_debug_adapter_schema(&mut conn, DEBUG_ADAPTER_SCHEMA);
        create_virtual_schema(
            &mut conn,
            &VsProps::new(STATS_VS, NAMESPACE).with_adapter_schema(DEBUG_ADAPTER_SCHEMA),
        );
        create_virtual_schema(
            &mut conn,
            &VsProps::new(STATS_DEFAULT_VS, NAMESPACE).with_adapter_schema(SCHEMA_NAME),
        );
    });
}

/// One direct-storage Parquet table, `rows`, behind the debug-level adapter.
fn stats_direct_vs() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        stats_vs();
        write_parquet_fixture(
            &format!("{STATS_DIRECT_BASE}rows/file1.parquet"),
            RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![Field::new(
                    "k",
                    DataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
            )
            .expect("build the direct-storage batch"),
        );
        create_virtual_schema_with_password(
            &mut exa_conn(),
            &VsProps::new(STATS_DIRECT_VS, "")
                .with_adapter_schema(DEBUG_ADAPTER_SCHEMA)
                .with_catalog_conn_name("STATS_DIRECT_CREDS")
                .with_catalog_kind("DIRECT_STORAGE"),
            STATS_DIRECT_BASE,
            &CatalogConnectionPassword {
                warehouse: String::new(),
                ..local_stack_connection_password()
            },
        );
    });
}

/// The fixture namespace reached only through the forward proxy.
fn stats_proxy_vs() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        stats_vs();
        proxy_virtual_schemas();
        create_virtual_schema_with_password(
            &mut exa_conn(),
            &VsProps::new(STATS_PROXY_VS, NAMESPACE).proxied("PROXY_STATS_CREDS"),
            ICEBERG_REST_VIA_PROXY,
            &local_stack_connection_password().via_proxy(),
        );
    });
}

fn table(vs: &str, name: &str) -> String {
    vs_table(vs, &name.to_uppercase())
}

/// `FROM <fact> f JOIN <dim> d ON f.K = d.K`, with `tail` appended.
fn fact_dim_join(vs: &str, select: &str, tail: &str) -> String {
    format!(
        "SELECT {select} FROM {} f JOIN {} d ON f.K = d.K {tail}",
        table(vs, FACT_TABLE),
        table(vs, DIM_TABLE)
    )
}

/// The pushdown SQL of `query`, and the statistics line of each leg it logs, from
/// `LHJOINSTATS` on, in the order written.
fn explain_with_legs(query: &str, legs: usize) -> (String, Vec<String>) {
    let output = ScriptOutput::since_now();
    let mut conn = exa_conn();
    output.attach(&mut conn);
    let pushed = explain_virtual_sql(&mut conn, query);
    let lines = output
        .wait_for_lines(MARKER, legs)
        .iter()
        .map(|line| line[line.find(MARKER).expect("a marked line")..].to_string())
        .collect();
    (pushed, lines)
}

/// The statistics lines of [`explain_with_legs`].
fn leg_lines(query: &str, legs: usize) -> Vec<String> {
    explain_with_legs(query, legs).1
}

/// One statistics entry: its snapshot id, and each blob's field ids and `ndv` property.
type StatisticsEntry = (i64, Vec<(Vec<i32>, Option<String>)>);

/// The statistics entries of `name`'s loaded metadata.
fn statistics_entries(name: &str) -> Vec<StatisticsEntry> {
    runtime().block_on(async {
        let catalog = build_seed_catalog(&iceberg_catalog_url(), "s3://warehouse/", "stats guard")
            .await
            .expect("the seed catalog");
        let ident = TableIdent::new(NamespaceIdent::new(NAMESPACE.to_string()), name.to_string());
        let loaded = catalog
            .load_table(&ident)
            .await
            .expect("load the fixture table");
        let mut entries: Vec<_> = loaded
            .metadata()
            .statistics_iter()
            .map(|file| {
                let blobs = file
                    .blob_metadata
                    .iter()
                    .map(|blob| (blob.fields.clone(), blob.properties.get("ndv").cloned()))
                    .collect();
                (file.snapshot_id, blobs)
            })
            .collect();
        entries.sort();
        entries
    })
}

/// Scenario: An Iceberg table answers from the statistics in its loaded metadata
#[test]
fn iceberg_join_logs_ndv_from_table_metadata() {
    stats_proxy_vs();
    assert_eq!(
        leg_lines(
            &fact_dim_join(STATS_VS, "f.ID, d.NAME", "WHERE d.NAME = 'n1'"),
            2
        ),
        [
            format!("{MARKER} relation=LHS_T0 table=STATS_FACT K={FACT_K_NDV}"),
            format!("{MARKER} relation=LHS_T1 table=STATS_DIM K={DIM_K_NDV} NAME={DIM_NAME_NDV}"),
        ]
    );

    let [statistics_reads, fact_loads, dim_loads] = count_proxy_requests(
        [".stats", "/tables/stats_fact", "/tables/stats_dim"],
        || {
            explain_virtual_sql(
                &mut exa_conn(),
                &fact_dim_join(STATS_PROXY_VS, "f.ID, d.NAME", "WHERE d.NAME = 'n1'"),
            );
        },
    );
    assert_eq!(statistics_reads, 0, "no statistics file is read");
    assert_eq!(
        (fact_loads, dim_loads),
        (1, 1),
        "each table costs its one load and no further catalog request"
    );
}

/// Scenario: An Iceberg column takes its newest statistic at or before the loaded snapshot
#[test]
fn iceberg_column_takes_its_newest_statistic() {
    stats_vs();
    let entries = statistics_entries(DIM_TABLE);
    assert_eq!(entries.len(), 2, "two statistics entries: {entries:?}");
    assert!(
        entries
            .iter()
            .any(|(_, blobs)| blobs == &[(vec![1], Some(DIM_K_NDV.to_string()))]),
        "the recomputed entry names only k: {entries:?}"
    );

    let lines = leg_lines(&fact_dim_join(STATS_VS, "d.NAME", "WHERE d.NAME = 'n1'"), 2);
    assert_eq!(
        lines[1],
        format!("{MARKER} relation=LHS_T1 table=STATS_DIM K={DIM_K_NDV} NAME={DIM_NAME_NDV}"),
        "k takes the recomputed count and name keeps the older one"
    );
}

/// Scenario: A table whose source holds no statistics answers no count
#[test]
fn tables_without_statistics_log_no_count() {
    stats_direct_vs();
    assert!(statistics_entries(NONE_TABLE).is_empty());
    let none = table(STATS_VS, NONE_TABLE);
    assert_eq!(
        leg_lines(
            &format!("SELECT a.K FROM {none} a JOIN {none} b ON a.K = b.K"),
            2
        ),
        [
            format!("{MARKER} relation=LHS_T0 table=STATS_NONE K=unknown"),
            format!("{MARKER} relation=LHS_T1 table=STATS_NONE K=unknown"),
        ]
    );
    let rows = table(STATS_DIRECT_VS, "rows");
    assert_eq!(
        leg_lines(
            &format!("SELECT a.K FROM {rows} a JOIN {rows} b ON a.K = b.K"),
            2
        ),
        [
            format!("{MARKER} relation=LHS_T0 table=ROWS K=unknown"),
            format!("{MARKER} relation=LHS_T1 table=ROWS K=unknown"),
        ]
    );
}

/// Scenario: A join request collects the counts of each leg's join and filter columns
#[test]
fn join_collects_counts_of_join_and_filter_columns_per_leg() {
    stats_vs();
    let three_legs = |tail: &str| {
        format!(
            "SELECT f.PAD FROM {} f JOIN {} d ON f.K = d.K AND d.NAME <> 'x' \
             LEFT JOIN {} n ON d.K = n.K {tail}",
            table(STATS_VS, FACT_TABLE),
            table(STATS_VS, DIM_TABLE),
            table(STATS_VS, NONE_TABLE),
        )
    };
    let expected = [
        format!("{MARKER} relation=LHS_T0 table=STATS_FACT ID=unknown K={FACT_K_NDV}"),
        format!("{MARKER} relation=LHS_T1 table=STATS_DIM K={DIM_K_NDV} NAME={DIM_NAME_NDV}"),
        format!("{MARKER} relation=LHS_T2 table=STATS_NONE K=unknown"),
    ];
    let (scanned, lines) = explain_with_legs(&three_legs("WHERE f.ID > 10"), 3);
    assert_eq!(lines, expected);
    assert!(scanned.contains("LAKEHOUSE_SCAN"), "{scanned}");
    // No fact file holds an id this high, so the request plans the empty result.
    let (empty, lines) = explain_with_legs(&three_legs("WHERE f.ID > 1000000"), 3);
    assert_eq!(lines, expected);
    assert!(
        empty.contains(EMPTY_RELATION) && !empty.contains("LAKEHOUSE_SCAN"),
        "the request plans the empty result: {empty}"
    );

    let none = table(STATS_VS, NONE_TABLE);
    assert_eq!(
        leg_lines(
            &format!("SELECT a.K FROM {none} a JOIN {none} b ON a.K = b.K WHERE b.K > 1"),
            2
        ),
        [
            format!("{MARKER} relation=LHS_T0 table=STATS_NONE K=unknown"),
            format!("{MARKER} relation=LHS_T1 table=STATS_NONE K=unknown"),
        ],
        "each occurrence of a self-join is asked on its own"
    );
}

/// Scenario: A request without a join collects no counts
#[test]
fn single_table_request_logs_no_join_statistics() {
    stats_vs();
    let dim = table(STATS_VS, DIM_TABLE);
    let output = ScriptOutput::since_now();
    let mut conn = exa_conn();
    output.attach(&mut conn);
    for query in [
        format!("SELECT K FROM {dim} WHERE NAME = 'n1'"),
        format!("SELECT K FROM {dim} WHERE NAME = 'n1' ORDER BY K LIMIT 3"),
        format!("SELECT NAME, COUNT(*) FROM {dim} WHERE K > 2 GROUP BY NAME"),
    ] {
        explain_virtual_sql(&mut conn, &query);
    }
    explain_virtual_sql(&mut conn, &fact_dim_join(STATS_VS, "d.NAME", ""));
    output.wait_for_lines(MARKER, 2);
    // Every connection read to its end: no earlier request's line can still arrive.
    output.wait_until_drained();
    let lines = output.lines(MARKER);
    assert_eq!(lines.len(), 2, "only the join logs statistics: {lines:?}");
    assert!(
        lines
            .iter()
            .all(|line| line.contains("table=STATS_FACT") || line.contains("table=STATS_DIM"))
    );
}

/// Scenario: The adapter logs the collected counts at debug level
#[test]
fn join_statistics_are_logged_only_at_debug_level() {
    stats_vs();
    let output = ScriptOutput::since_now();
    let mut conn = exa_conn();
    output.attach(&mut conn);
    explain_virtual_sql(&mut conn, &fact_dim_join(STATS_DEFAULT_VS, "d.NAME", ""));
    // The debug-level adapter joins other tables, so its lines show the default one wrote none.
    let none = table(STATS_VS, NONE_TABLE);
    explain_virtual_sql(
        &mut conn,
        &format!("SELECT a.K FROM {none} a JOIN {none} b ON a.K = b.K"),
    );
    output.wait_for_lines(MARKER, 2);
    output.wait_until_drained();
    let lines = output.lines(MARKER);
    assert!(
        lines.iter().all(|line| line.contains("table=STATS_NONE")),
        "the default level writes no statistics line: {lines:?}"
    );
}

/// Scenario: Collected counts change no join plan
#[test]
fn statistics_leave_the_join_plan_to_the_byte_rules() {
    stats_vs();
    // STATS_DIM is the smaller leg by bytes and holds the higher count on K.
    let pushed = explain_virtual_sql(
        &mut exa_conn(),
        &fact_dim_join(STATS_VS, "f.ID, d.NAME", "WHERE d.NAME = 'n1'"),
    );
    assert!(has_broadcast_join_block(&pushed), "{pushed}");
    assert!(
        pushed.contains("\"dimension_alias\":\"LHS_T1\""),
        "STATS_DIM is broadcast: {pushed}"
    );
    assert!(
        !pushed.contains("ndv"),
        "the pushdown carries no count: {pushed}"
    );

    // k = id % 5 + 1 matches the dimension's k 1 and 5 (name 'n1'), 4000 fact rows each.
    let mut conn = exa_conn();
    assert_eq!(
        conn.query_columns(&fact_dim_join(
            STATS_VS,
            "d.K, COUNT(*)",
            "WHERE d.NAME = 'n1' GROUP BY d.K ORDER BY d.K"
        )),
        [
            // BIGINT maps to DECIMAL(19,0), which the WebSocket API returns as text.
            vec![serde_json::json!("1"), serde_json::json!("5")],
            vec![serde_json::json!(4000), serde_json::json!(4000)],
        ]
    );
}
