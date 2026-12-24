//! Every test uses its own Iceberg namespace and Virtual Schema: these scenarios mutate the
//! catalog out of band, and doing so in the shared `e2e_lakehouse` namespace would break every
//! other module's `createVirtualSchema` for the rest of the Docker session.

use crate::common::e2e_harness::*;
use crate::common::exasol_ws::ExaConn;
use crate::common::seed::rest_replace_current_schema;
use crate::common::stack::{
    CatalogConnectionPassword, build_create_connection_sql, iceberg_catalog_url,
    iceberg_catalog_url_internal, local_stack_connection_password, proxy_url_internal,
};
use crate::common::timestamp_precision::live_engine_version;
use crate::fixtures::{
    append_file, drop_table_if_exists, ensure_id_val_table, id_val_schema, load, seed_catalog,
    stack, vs_table,
};

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use iceberg::spec::{
    NestedField, NestedFieldRef, PrimitiveType, Schema as IcebergSchema, Type, UnboundPartitionSpec,
};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use serde_json::Value as Json;

use std::collections::HashMap;
use std::sync::Arc;

/// Distinct from other modules' connection so the unreachable-catalog test's
/// `CREATE OR REPLACE CONNECTION` cannot race with them.
const CATALOG_CONN_NAME: &str = "REFRESH_CATALOG_CREDS";

const NS_REENUM: &str = "e2e_refresh_reenum";
const NS_COLCHANGE: &str = "e2e_refresh_colchange";
const NS_SETPROPS_A: &str = "e2e_refresh_setprops_a";
const NS_SETPROPS_B: &str = "e2e_refresh_setprops_b";
const NS_UNREACHABLE: &str = "e2e_refresh_unreachable";
const NS_PARTIAL: &str = "e2e_refresh_partial";
const NS_COLLISION: &str = "e2e_refresh_collision";
const NS_NOTES: &str = "e2e_refresh_notes";
const NS_RENOTES: &str = "e2e_refresh_renotes";
const NS_RENAME: &str = "e2e_refresh_rename";
const NS_DROP: &str = "e2e_refresh_drop";
const NS_OPTIONAL: &str = "e2e_refresh_optional";
const NS_SWAP: &str = "e2e_refresh_swap";
const NS_DROPPED_TABLE: &str = "e2e_refresh_dropped_table";
const NS_NOT_NULL: &str = "e2e_refresh_not_null";

fn refresh_props<'a>(vs_name: &'a str, namespace: &'a str) -> VsProps<'a> {
    VsProps::new(vs_name, namespace).with_catalog_conn_name(CATALOG_CONN_NAME)
}

fn create_virtual_schema(conn: &mut ExaConn, vs_name: &str, namespace: &str) {
    crate::common::e2e_harness::create_virtual_schema(conn, &refresh_props(vs_name, namespace));
}

/// Existing rows project `new_col` as NULL: no `initial-default` is set.
fn id_val_schema_with_new_col(schema_id: i32) -> IcebergSchema {
    IcebergSchema::builder()
        .with_schema_id(schema_id)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "val", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(3, "new_col", Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()
        .expect("build id+val+new_col Iceberg schema")
}

/// Collision detection runs before any per-table resolution, so no data file is needed.
pub(crate) async fn create_empty_table(
    catalog: &impl Catalog,
    ns: &NamespaceIdent,
    table_name: &str,
    schema: IcebergSchema,
) {
    if !catalog
        .namespace_exists(ns)
        .await
        .unwrap_or_else(|e| panic!("check namespace {}: {e}", ns.join(".")))
    {
        let _ = catalog.create_namespace(ns, HashMap::new()).await;
    }
    let ident = TableIdent::new(ns.clone(), table_name.to_string());
    if catalog
        .table_exists(&ident)
        .await
        .unwrap_or_else(|e| panic!("check table {}.{}: {e}", ns.join("."), table_name))
    {
        return;
    }
    let creation = TableCreation::builder()
        .name(table_name.to_string())
        .schema(schema)
        .partition_spec(UnboundPartitionSpec::builder().with_spec_id(0).build())
        .properties(HashMap::new())
        .build();
    let _ = catalog.create_table(ns, creation).await;
}

/// A table an earlier run left corrupt fails the existence check, so a reset drops without asking.
async fn drop_table_ignoring_missing(
    catalog: &impl Catalog,
    ns: &NamespaceIdent,
    table_name: &str,
) {
    let ident = TableIdent::new(ns.clone(), table_name.to_string());
    match catalog.drop_table(&ident).await {
        Ok(()) => {}
        Err(e) if e.kind() == iceberg::ErrorKind::TableNotFound => {}
        Err(e) => panic!("drop table {}.{table_name}: {e}", ns.join(".")),
    }
}

/// Scenario: Refresh re-enumerates the namespace and returns a refresh response
/// Scenario: Create virtual schema records each table's catalog identifier in the table's adapterNotes
/// Scenario: Refresh rebuilds every identifier note and preserves other adapter notes
/// Scenario: Enumeration fans out concurrently and loads only the current schema
#[test]
fn refresh_reenumerates_namespace() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-reenum");

    let reenum_ns = NamespaceIdent::new(NS_REENUM.to_string());
    rt.block_on(drop_table_if_exists(&catalog, &reenum_ns, "t_orig"));
    rt.block_on(drop_table_if_exists(&catalog, &reenum_ns, "t_new"));

    rt.block_on(ensure_id_val_table(&catalog, NS_REENUM, "t_orig", 1, 10.0));
    // More tables than the catalog fan-out, in sibling and nested namespaces, each with its own
    // column, so a load answered for the wrong table would declare the wrong column.
    let fan_out: Vec<(Vec<&str>, String)> = (0..20)
        .map(|i| {
            let below: Vec<&str> = match i {
                0..10 => vec![],
                10..15 => vec!["a"],
                15..18 => vec!["a", "b"],
                _ => vec!["c"],
            };
            (below, format!("w{i:02}"))
        })
        .collect();
    for (below, table) in &fan_out {
        let ns = NamespaceIdent::from_strs(std::iter::once(NS_REENUM).chain(below.iter().copied()))
            .expect("build fan-out namespace");
        let column = format!("c_{table}");
        rt.block_on(create_empty_table(
            &catalog,
            &ns,
            table,
            schema_of(0, &[long_field(1, &column, false)]),
        ));
    }

    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_REENUM_VS", NS_REENUM);
    for (below, table) in &fan_out {
        let exasol_name = below
            .iter()
            .copied()
            .chain([table.as_str()])
            .collect::<Vec<_>>()
            .join("__");
        let columns: Vec<String> = declared_types(&mut conn, "REFRESH_REENUM_VS", &exasol_name)
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(
            columns,
            [format!("C_{}", table.to_uppercase())],
            "{exasol_name} must declare its own column"
        );
    }

    let id = conn.query_scalar_i64(&format!(
        "SELECT id FROM {}",
        vs_table("REFRESH_REENUM_VS", "t_orig")
    ));
    assert_eq!(id, 1, "T_ORIG must be queryable right after CREATE");
    assert_eq!(
        identifier_note(&mut conn, "REFRESH_REENUM_VS", "T_ORIG").as_deref(),
        Some("e2e_refresh_reenum.t_orig"),
        "CREATE must record T_ORIG's catalog identifier in its identifier note"
    );

    let resp = conn.try_execute(&format!(
        "SELECT * FROM {}",
        vs_table("REFRESH_REENUM_VS", "t_new")
    ));
    assert_eq!(
        resp["status"].as_str(),
        Some("error"),
        "T_NEW must be unknown before it exists in the catalog and before REFRESH: {resp}"
    );

    rt.block_on(ensure_id_val_table(&catalog, NS_REENUM, "t_new", 42, 99.0));

    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_REENUM_VS REFRESH");

    let id = conn.query_scalar_i64(&format!(
        "SELECT id FROM {}",
        vs_table("REFRESH_REENUM_VS", "t_new")
    ));
    assert_eq!(
        id, 42,
        "T_NEW must be queryable after REFRESH re-enumerates the namespace"
    );
    for (table, identifier) in [
        ("T_ORIG", "e2e_refresh_reenum.t_orig"),
        ("T_NEW", "e2e_refresh_reenum.t_new"),
    ] {
        assert_eq!(
            identifier_note(&mut conn, "REFRESH_REENUM_VS", table).as_deref(),
            Some(identifier),
            "REFRESH must leave {table} with its identifier note"
        );
    }
}

#[test]
fn refresh_reflects_added_table_and_column_change() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-colchange");

    rt.block_on(ensure_id_val_table(&catalog, NS_COLCHANGE, "evt", 1, 10.0));

    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_COLCHANGE_VS", NS_COLCHANGE);

    let val = conn.query_columns(&format!(
        "SELECT val FROM {}",
        vs_table("REFRESH_COLCHANGE_VS", "evt")
    ));
    assert_eq!(val[0].len(), 1, "EVT must be queryable right after CREATE");

    let resp = conn.try_execute(&format!(
        "SELECT new_col FROM {}",
        vs_table("REFRESH_COLCHANGE_VS", "evt")
    ));
    assert_eq!(
        resp["status"].as_str(),
        Some("error"),
        "NEW_COL must be unknown to Exasol before REFRESH: {resp}"
    );

    rt.block_on(evolve_schema(
        &catalog,
        NS_COLCHANGE,
        "evt",
        id_val_schema_with_new_col,
    ));

    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_COLCHANGE_VS REFRESH");

    let cols = conn.query_columns(&format!(
        "SELECT id, new_col FROM {}",
        vs_table("REFRESH_COLCHANGE_VS", "evt")
    ));
    assert_eq!(
        cols[0].len(),
        1,
        "expected exactly the one pre-existing row after REFRESH: {cols:?}"
    );
    assert!(
        cols[1][0].is_null(),
        "NEW_COL for the pre-existing row must be NULL (absent from the data \
         file, no initial-default): {cols:?}"
    );
}

#[test]
fn set_properties_retargets_namespace() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-setprops");

    rt.block_on(ensure_id_val_table(
        &catalog,
        NS_SETPROPS_A,
        "a_tbl",
        100,
        1.0,
    ));
    rt.block_on(ensure_id_val_table(
        &catalog,
        NS_SETPROPS_B,
        "b_tbl",
        200,
        2.0,
    ));

    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_SETPROPS_VS", NS_SETPROPS_A);

    let id = conn.query_scalar_i64(&format!(
        "SELECT id FROM {}",
        vs_table("REFRESH_SETPROPS_VS", "a_tbl")
    ));
    assert_eq!(
        id, 100,
        "A_TBL must be queryable under the original namespace"
    );

    let resp = conn.try_execute(&format!(
        "SELECT * FROM {}",
        vs_table("REFRESH_SETPROPS_VS", "b_tbl")
    ));
    assert_eq!(
        resp["status"].as_str(),
        Some("error"),
        "B_TBL must be unknown while the VS targets the A namespace: {resp}"
    );

    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA REFRESH_SETPROPS_VS SET NAMESPACE='{NS_SETPROPS_B}'"
    ));

    let id = conn.query_scalar_i64(&format!(
        "SELECT id FROM {}",
        vs_table("REFRESH_SETPROPS_VS", "b_tbl")
    ));
    assert_eq!(
        id, 200,
        "B_TBL must be queryable after setProperties re-targets the namespace"
    );

    let resp = conn.try_execute(&format!(
        "SELECT * FROM {}",
        vs_table("REFRESH_SETPROPS_VS", "a_tbl")
    ));
    assert_eq!(
        resp["status"].as_str(),
        Some("error"),
        "A_TBL must no longer be registered — a full refresh rebuilds from \
         the newly targeted namespace, never a merge of both: {resp}"
    );
}

#[test]
fn refresh_unreachable_catalog_redacts_credentials() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-unreachable");
    rt.block_on(ensure_id_val_table(
        &catalog,
        NS_UNREACHABLE,
        "u_tbl",
        1,
        1.0,
    ));

    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_UNREACHABLE_VS", NS_UNREACHABLE);

    let id = conn.query_scalar_i64(&format!(
        "SELECT id FROM {}",
        vs_table("REFRESH_UNREACHABLE_VS", "u_tbl")
    ));
    assert_eq!(
        id, 1,
        "U_TBL must be queryable before the connection is broken"
    );

    let bogus_password = CatalogConnectionPassword {
        warehouse: "s3://warehouse/".to_string(),
        endpoint: "http://does-not-exist.invalid:9000".to_string(),
        region: "us-east-1".to_string(),
        access_key: "SUPER_SECRET_KEY".to_string(),
        secret_key: "SUPER_SECRET_VALUE".to_string(),
        session_token: None,
        path_style: true,
        use_sigv4: false,
        use_vended_credentials: false,
        ..Default::default()
    };
    let bogus_uri = "http://does-not-exist.invalid:8181";
    let replace_conn_sql =
        build_create_connection_sql(CATALOG_CONN_NAME, bogus_uri, &bogus_password);
    conn.execute(&replace_conn_sql);

    let msg = query_error(
        &mut conn,
        "ALTER VIRTUAL SCHEMA REFRESH_UNREACHABLE_VS REFRESH",
    );
    assert!(
        !msg.contains("SUPER_SECRET_KEY") && !msg.contains("SUPER_SECRET_VALUE"),
        "refresh error message must not leak credentials: {msg}"
    );

    // Restore so later runs are not left with a broken connection.
    let create_conn_sql = build_create_connection_sql(
        CATALOG_CONN_NAME,
        &iceberg_catalog_url_internal(),
        &local_stack_connection_password(),
    );
    conn.execute(&create_conn_sql);
}

/// Scenario: A failed loadTable names the table it loads
#[test]
fn pushdown_over_a_table_dropped_from_the_catalog_names_the_table() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-dropped-table");
    let ns = NamespaceIdent::new(NS_DROPPED_TABLE.to_string());
    rt.block_on(drop_table_if_exists(&catalog, &ns, "d_tbl"));
    rt.block_on(ensure_id_val_table(
        &catalog,
        NS_DROPPED_TABLE,
        "d_tbl",
        1,
        1.0,
    ));

    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_DROPPED_TABLE_VS", NS_DROPPED_TABLE);

    let id = conn.query_scalar_i64(&format!(
        "SELECT id FROM {}",
        vs_table("REFRESH_DROPPED_TABLE_VS", "d_tbl")
    ));
    assert_eq!(
        id, 1,
        "D_TBL must be queryable before it is dropped from the catalog"
    );

    rt.block_on(drop_table_ignoring_missing(&catalog, &ns, "d_tbl"));

    let identifier = format!("{NS_DROPPED_TABLE}.d_tbl");
    assert_query_fails(
        &mut conn,
        &format!(
            "SELECT * FROM {}",
            vs_table("REFRESH_DROPPED_TABLE_VS", "d_tbl")
        ),
        &[identifier.as_str(), "HTTP 404"],
    );
}

/// Hands out the same three tables as the engine adapter's listing, but writes no table-level
/// identifier note, as an adapter that predates it did.
const LEGACY_ADAPTER_BODY: &str = r#"local cjson = require("cjson")

local COLUMNS = '[{"name": "ID", "dataType": {"type": "DECIMAL", "precision": 20, "scale": 0}}, '
    .. '{"name": "VAL", "dataType": {"type": "DOUBLE"}}]'

function adapter_call(request_json)
    local kind = cjson.decode(request_json)["type"]
    if kind == "getCapabilities" then
        return '{"type": "getCapabilities", "capabilities": []}'
    end
    if kind == "createVirtualSchema" then
        local tables = {}
        for _, name in ipairs({"TABLE_ONE", "TABLE_TWO", "TABLE_THREE"}) do
            tables[#tables + 1] = '{"name": "' .. name .. '", "columns": ' .. COLUMNS .. '}'
        end
        return '{"type": "createVirtualSchema", "schemaMetadata": {"tables": ['
            .. table.concat(tables, ", ") .. ']}}'
    end
    return cjson.encode({type = kind})
end
"#;

/// A schema of its own, so replacing the adapter script cannot touch the shared one.
const PARTIAL_ADAPTER_SCHEMA: &str = "REFRESH_PARTIAL_ADAPTER";
const PARTIAL_VS: &str = "REFRESH_PARTIAL_VS";

/// `(table, id, val)`; `table_one` and `table_two` share an id so that they join.
const PARTIAL_TABLES: [(&str, i64, f64); 3] = [
    ("table_one", 1, 10.0),
    ("table_two", 1, 20.0),
    ("table_three", 3, 30.0),
];

fn create_legacy_virtual_schema(conn: &mut ExaConn) {
    conn.execute(&format!(
        "CREATE SCHEMA IF NOT EXISTS {PARTIAL_ADAPTER_SCHEMA}"
    ));
    conn.execute(&format!(
        "CREATE OR REPLACE LUA ADAPTER SCRIPT {PARTIAL_ADAPTER_SCHEMA}.{ADAPTER_SCRIPT_NAME} AS\n{LEGACY_ADAPTER_BODY}\n/"
    ));
    crate::common::e2e_harness::create_virtual_schema(
        conn,
        &refresh_props(PARTIAL_VS, NS_PARTIAL)
            .with_adapter_schema(PARTIAL_ADAPTER_SCHEMA)
            .without_parallelism_factor(),
    );
}

/// Scenario: Refresh rebuilds every identifier note and preserves other adapter notes
/// Scenario: A table that cannot be read fails the request under every catalog kind
/// Scenario: A partial refresh returns only the requested tables and keeps the others
/// Scenario: A partial refresh drops a requested virtual table the source no longer serves
/// Scenario: A partial refresh loads the metadata of the requested tables only
/// Scenario: A scoped refresh lists Iceberg identifiers and loads the requested tables on one session
/// Scenario: Pushdown derives the scanned Iceberg table from the involved virtual table
/// Scenario: Each join leg resolves its catalog identifier from its own identifier note
#[test]
fn refresh_tables_heals_and_refreshes_only_the_requested_tables() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-partial");
    let namespace = NamespaceIdent::new(NS_PARTIAL.to_string());
    for (table, id, val) in PARTIAL_TABLES {
        rt.block_on(drop_table_ignoring_missing(&catalog, &namespace, table));
        rt.block_on(ensure_id_val_table(&catalog, NS_PARTIAL, table, id, val));
    }

    let mut conn = exa_conn();
    create_legacy_virtual_schema(&mut conn);
    create_schema_and_scripts_in(&mut conn, PARTIAL_ADAPTER_SCHEMA);

    let single = format!("SELECT id FROM {}", vs_table(PARTIAL_VS, "table_one"));
    let join = format!(
        "SELECT a.val, b.val FROM {} a JOIN {} b ON a.id = b.id",
        vs_table(PARTIAL_VS, "table_one"),
        vs_table(PARTIAL_VS, "table_two")
    );
    let unhealed = ["TABLE_ONE", "ALTER VIRTUAL SCHEMA ... REFRESH"];
    assert_query_fails(&mut conn, &single, &unhealed);
    assert_query_fails(&mut conn, &join, &unhealed);

    for table in ["table_one", "table_two"] {
        rt.block_on(evolve_schema(
            &catalog,
            NS_PARTIAL,
            table,
            id_val_schema_with_new_col,
        ));
    }
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {PARTIAL_VS} REFRESH TABLES TABLE_ONE"
    ));

    let rows = conn.query_columns(&format!(
        "SELECT id, new_col FROM {}",
        vs_table(PARTIAL_VS, "table_one")
    ));
    assert_eq!(rows[0].len(), 1, "TABLE_ONE must return its row: {rows:?}");
    assert!(rows[1][0].is_null(), "NEW_COL reads NULL: {rows:?}");
    assert_eq!(
        identifier_note(&mut conn, PARTIAL_VS, "TABLE_ONE").as_deref(),
        Some(format!("{NS_PARTIAL}.table_one").as_str()),
        "REFRESH TABLES TABLE_ONE must write TABLE_ONE's identifier note"
    );
    assert!(
        !declares_column(&mut conn, "TABLE_TWO", "NEW_COL"),
        "REFRESH TABLES TABLE_ONE must leave TABLE_TWO's declaration alone"
    );
    let unhealed_two = ["TABLE_TWO", "ALTER VIRTUAL SCHEMA ... REFRESH"];
    let two_only = format!("SELECT id FROM {}", vs_table(PARTIAL_VS, "table_two"));
    assert_query_fails(&mut conn, &two_only, &unhealed_two);
    assert_query_fails(&mut conn, &join, &unhealed_two);

    conn.execute(&format!("ALTER VIRTUAL SCHEMA {PARTIAL_VS} REFRESH"));

    assert_eq!(conn.query_scalar_i64(&single), 1);
    let joined = conn.query_columns(&join);
    assert_eq!(
        joined[0].len(),
        1,
        "the join must return its one row: {joined:?}"
    );
    assert_eq!(parse_numeric(&joined[0][0]), 10.0);
    assert_eq!(parse_numeric(&joined[1][0]), 20.0);
    for (table, _, _) in PARTIAL_TABLES {
        assert_eq!(
            identifier_note(&mut conn, PARTIAL_VS, &table.to_uppercase()).as_deref(),
            Some(format!("{NS_PARTIAL}.{table}").as_str()),
            "REFRESH must write the identifier note of {table}"
        );
    }
    assert!(
        declares_column(&mut conn, "TABLE_TWO", "NEW_COL"),
        "a full REFRESH must declare TABLE_TWO's NEW_COL"
    );

    // `scripts/proxy/filter` answers TABLE_THREE's `loadTable` with 403.
    let three_declaration = declared_types(&mut conn, PARTIAL_VS, "TABLE_THREE");
    create_proxied_schema_and_scripts(
        &mut conn,
        PARTIAL_ADAPTER_SCHEMA,
        &[("HTTP_PROXY", proxy_url_internal().as_str())],
        &[],
        &[],
    );
    assert_query_fails(
        &mut conn,
        &format!("ALTER VIRTUAL SCHEMA {PARTIAL_VS} REFRESH"),
        &[
            "table 'TABLE_THREE' cannot be read",
            &format!("{NS_PARTIAL}.table_three"),
            "403",
            "TABLE_EXCLUDE",
        ],
    );
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {PARTIAL_VS} REFRESH TABLES TABLE_ONE"
    ));
    assert_eq!(
        declared_types(&mut conn, PARTIAL_VS, "TABLE_THREE"),
        three_declaration,
        "TABLE_THREE must keep its declaration"
    );

    rt.block_on(catalog.drop_table(&TableIdent::new(namespace.clone(), "table_two".to_string())))
        .unwrap_or_else(|e| panic!("drop table_two: {e}"));
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {PARTIAL_VS} REFRESH TABLES TABLE_TWO NO_SUCH_TABLE"
    ));
    let declared = enumerated_table_names(&mut conn, PARTIAL_VS);
    assert!(
        !declared.contains(&"TABLE_TWO".to_string()),
        "the dropped TABLE_TWO must be gone: {declared:?}"
    );
    assert_eq!(conn.query_scalar_i64(&single), 1);
    assert_eq!(
        declared_types(&mut conn, PARTIAL_VS, "TABLE_THREE"),
        three_declaration,
        "TABLE_THREE must stay declared"
    );

    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {PARTIAL_VS} SET TABLE_EXCLUDE = 'TABLE_THREE'"
    ));
    assert_eq!(
        enumerated_table_names(&mut conn, PARTIAL_VS),
        ["TABLE_ONE"],
        "excluding the refused table must let the statement succeed"
    );
}

fn declares_column(conn: &mut ExaConn, table: &str, column: &str) -> bool {
    declared_types(conn, PARTIAL_VS, table)
        .iter()
        .any(|(name, _)| name == column)
}

/// Scenario: Create virtual schema records each table's catalog identifier in the table's adapterNotes
/// Scenario: A partial refresh resolves each requested name as a full refresh would
/// Scenario: Multi-level Iceberg namespaces flatten deterministically into Exasol table names
#[test]
fn refresh_flatten_collision_returns_same_error_as_create() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-collision");

    let top_ns = NamespaceIdent::new(NS_COLLISION.to_string());
    let eu_ns = NamespaceIdent::from_vec(vec![NS_COLLISION.to_string(), "eu".to_string()])
        .expect("build descendant NamespaceIdent");

    rt.block_on(drop_table_if_exists(&catalog, &top_ns, "baseline"));
    rt.block_on(drop_table_if_exists(&catalog, &top_ns, "eu__orders"));
    rt.block_on(drop_table_if_exists(&catalog, &eu_ns, "orders"));

    rt.block_on(create_empty_table(
        &catalog,
        &top_ns,
        "baseline",
        id_val_schema(0),
    ));
    rt.block_on(create_empty_table(
        &catalog,
        &eu_ns,
        "orders",
        id_val_schema(0),
    ));

    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_COLLISION_VS", NS_COLLISION);
    assert_eq!(
        identifier_note(&mut conn, "REFRESH_COLLISION_VS", "EU__ORDERS").as_deref(),
        Some(format!("{NS_COLLISION}.eu.orders").as_str()),
        "a descendant namespace's table records its multi-level identifier"
    );

    let resp = conn.try_execute(&format!(
        "SELECT * FROM {}",
        vs_table("REFRESH_COLLISION_VS", "baseline")
    ));
    assert_eq!(
        resp["status"].as_str(),
        Some("ok"),
        "BASELINE must be queryable before the collision is introduced: {resp}"
    );

    // Direct `eu__orders` and descendant `eu.orders` both flatten to `EU__ORDERS`.
    rt.block_on(create_empty_table(
        &catalog,
        &top_ns,
        "eu__orders",
        id_val_schema(0),
    ));

    let refresh_msg = query_error(
        &mut conn,
        "ALTER VIRTUAL SCHEMA REFRESH_COLLISION_VS REFRESH",
    );
    assert!(
        refresh_msg.contains("EU__ORDERS"),
        "refresh's collision error must name the colliding Exasol table name: {refresh_msg}"
    );
    assert!(
        refresh_msg.contains("collision"),
        "refresh's collision error must mention 'collision': {refresh_msg}"
    );

    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_COLLISION_VS REFRESH TABLES BASELINE");
    let partial_msg = query_error(
        &mut conn,
        "ALTER VIRTUAL SCHEMA REFRESH_COLLISION_VS REFRESH TABLES EU__ORDERS",
    );
    assert!(
        partial_msg.contains("EU__ORDERS") && partial_msg.contains("collision"),
        "REFRESH TABLES EU__ORDERS loads both colliding tables and fails as REFRESH does: \
         {partial_msg}"
    );

    let create_msg = error_text(
        &try_create_virtual_schema(
            &mut conn,
            &refresh_props("REFRESH_COLLISION_CREATE_VS", NS_COLLISION),
        ),
        "CREATE over the colliding namespace",
    );
    assert!(
        create_msg.contains("EU__ORDERS") && create_msg.contains("collision"),
        "createVirtualSchema's collision error must have the same shape as \
         refresh's (same colliding name, same 'collision' wording): {create_msg}"
    );
}

pub(crate) fn long_field(id: i32, name: &str, required: bool) -> NestedFieldRef {
    NestedField::new(id, name, Type::Primitive(PrimitiveType::Long), required).into()
}

pub(crate) fn schema_of(schema_id: i32, fields: &[NestedFieldRef]) -> IcebergSchema {
    IcebergSchema::builder()
        .with_schema_id(schema_id)
        .with_fields(fields.to_vec())
        .build()
        .expect("a valid Iceberg schema")
}

/// One data file's rows: `long` columns named and nullable as `fields` declares them.
fn long_batch(fields: &[NestedFieldRef], columns: &[&[Option<i64>]]) -> RecordBatch {
    let schema = ArrowSchema::new(
        fields
            .iter()
            .map(|field| Field::new(field.name.as_str(), DataType::Int64, !field.required))
            .collect::<Vec<_>>(),
    );
    let arrays = columns
        .iter()
        .map(|values| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef)
        .collect();
    RecordBatch::try_new(Arc::new(schema), arrays).expect("a valid long RecordBatch")
}

/// Drops a prior run's table, then creates it with `fields` and one data file per batch.
async fn fresh_table(
    catalog: &impl Catalog,
    namespace: &str,
    table: &str,
    fields: &[NestedFieldRef],
    files: Vec<RecordBatch>,
) {
    drop_table_if_exists(catalog, &NamespaceIdent::new(namespace.to_string()), table).await;
    crate::common::seed::create_and_append_files(
        catalog,
        namespace,
        table,
        schema_of(0, fields),
        files.into_iter().map(std::iter::once),
    )
    .await
    .unwrap_or_else(|e| panic!("seed {namespace}.{table}: {e}"));
}

/// Commits `schema(next id)` as the table's current schema, out of band and with no `REFRESH`.
async fn evolve_schema(
    catalog: &impl Catalog,
    namespace: &str,
    table: &str,
    schema: impl FnOnce(i32) -> IcebergSchema,
) {
    let current = load(catalog, namespace, table)
        .await
        .metadata()
        .current_schema_id();
    rest_replace_current_schema(
        &iceberg_catalog_url(),
        namespace,
        table,
        current,
        schema(current + 1),
    )
    .await
    .unwrap_or_else(|e| panic!("evolve {namespace}.{table}: {e}"));
}

fn source_type(notes: &[(String, Json)], column: &str) -> Json {
    note_of(notes, column)["sourceType"].clone()
}

/// Scenario: Every declared column carries its source shape in its adapterNotes
#[test]
fn iceberg_columns_persist_source_notes() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-notes");
    let fields = [long_field(1, "id", true), long_field(2, "score", false)];
    rt.block_on(fresh_table(
        &catalog,
        NS_NOTES,
        "orders",
        &fields,
        vec![long_batch(&fields, &[&[Some(1)], &[Some(10)]])],
    ));

    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_NOTES_VS", NS_NOTES);
    let notes = column_adapter_notes(&mut conn, "REFRESH_NOTES_VS", "ORDERS");

    // Whole-note equality also proves no partition, no refusal, and no credential member.
    assert_eq!(
        notes,
        [
            (
                "ID".to_string(),
                serde_json::json!({"sourceType":
                    {"field_id": 1, "name": "id", "arrow_type": "int64", "nullable": false}})
            ),
            (
                "SCORE".to_string(),
                serde_json::json!({"sourceType":
                    {"field_id": 2, "name": "score", "arrow_type": "int64", "nullable": true}})
            ),
        ]
    );
}

/// Scenario: Refresh and set properties rebuild every column note from the source
#[test]
fn refresh_and_set_properties_rebuild_column_notes_from_the_source() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-renotes");
    let fields = [long_field(1, "id", true), long_field(2, "score", false)];
    rt.block_on(fresh_table(
        &catalog,
        NS_RENOTES,
        "scores",
        &fields,
        vec![long_batch(&fields, &[&[Some(1)], &[Some(10)]])],
    ));
    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_RENOTES_VS", NS_RENOTES);
    create_virtual_schema(&mut conn, "SETPROPS_RENOTES_VS", NS_RENOTES);

    let renamed_with_sibling = [
        long_field(1, "id", true),
        long_field(2, "rating", false),
        long_field(3, "extra", false),
    ];
    rt.block_on(evolve_schema(&catalog, NS_RENOTES, "scores", |id| {
        schema_of(id, &renamed_with_sibling)
    }));
    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_RENOTES_VS REFRESH");
    conn.execute("ALTER VIRTUAL SCHEMA SETPROPS_RENOTES_VS SET PARALLELISM_FACTOR = '2'");

    for vs_name in ["REFRESH_RENOTES_VS", "SETPROPS_RENOTES_VS"] {
        let notes = column_adapter_notes(&mut conn, vs_name, "SCORES");
        let columns: Vec<&str> = notes.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(columns, ["EXTRA", "ID", "RATING"], "{vs_name}");
        let rating = source_type(&notes, "RATING");
        assert_eq!(
            (&rating["name"], &rating["field_id"]),
            (&Json::from("rating"), &Json::from(2)),
            "{vs_name}: RATING's note carries the source name now and the id `score` carried"
        );
        assert_eq!(source_type(&notes, "EXTRA")["field_id"], 3, "{vs_name}");
    }

    let with_bonus = [
        long_field(1, "id", true),
        long_field(2, "rating", false),
        long_field(3, "extra", false),
        long_field(4, "bonus", false),
    ];
    rt.block_on(evolve_schema(&catalog, NS_RENOTES, "scores", |id| {
        schema_of(id, &with_bonus)
    }));
    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_RENOTES_VS REFRESH TABLES SCORES");

    let notes = column_adapter_notes(&mut conn, "REFRESH_RENOTES_VS", "SCORES");
    let columns: Vec<&str> = notes.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(columns, ["BONUS", "EXTRA", "ID", "RATING"]);
    assert_eq!(
        (
            &source_type(&notes, "RATING")["name"],
            &source_type(&notes, "BONUS")["field_id"]
        ),
        (&Json::from("rating"), &Json::from(4)),
        "REFRESH TABLES SCORES must rebuild every column note from the source"
    );
}

/// Scenario: A column renamed at the source after the last REFRESH reads under its declared name
#[test]
fn renamed_iceberg_column_reads_under_its_declared_name() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-rename");
    let fields = [long_field(1, "id", true), long_field(2, "score", false)];
    rt.block_on(fresh_table(
        &catalog,
        NS_RENAME,
        "scores",
        &fields,
        vec![long_batch(
            &fields,
            &[&[Some(1), Some(2)], &[Some(10), Some(20)]],
        )],
    ));
    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_RENAME_VS", NS_RENAME);
    let renamed = [long_field(1, "id", true), long_field(2, "rating", false)];
    rt.block_on(evolve_schema(&catalog, NS_RENAME, "scores", |id| {
        schema_of(id, &renamed)
    }));

    let table = vs_table("REFRESH_RENAME_VS", "scores");
    assert_text_columns(
        &mut conn,
        &format!("SELECT ID, SCORE FROM {table} ORDER BY ID"),
        &[[Some("1"), Some("2")], [Some("10"), Some("20")]],
    );
    query_error(&mut conn, &format!("SELECT RATING FROM {table}"));

    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_RENAME_VS REFRESH");
    assert_text_columns(
        &mut conn,
        &format!("SELECT ID, RATING FROM {table} ORDER BY ID"),
        &[[Some("1"), Some("2")], [Some("10"), Some("20")]],
    );
}

/// Scenario: A column dropped at the source after the last REFRESH reads what older data files store
#[test]
fn dropped_iceberg_column_reads_what_older_files_store() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-drop");
    let fields = [
        long_field(1, "id", true),
        long_field(2, "note", false),
        long_field(3, "required_marker", true),
    ];
    rt.block_on(fresh_table(
        &catalog,
        NS_DROP,
        "notes_t",
        &fields,
        vec![long_batch(
            &fields,
            &[
                &[Some(1), Some(2)],
                &[Some(10), Some(20)],
                &[Some(5), Some(6)],
            ],
        )],
    ));
    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_DROP_VS", NS_DROP);
    let dropped = [long_field(1, "id", true)];
    rt.block_on(evolve_schema(&catalog, NS_DROP, "notes_t", |id| {
        schema_of(id, &dropped)
    }));
    rt.block_on(append_file(
        &catalog,
        NS_DROP,
        "notes_t",
        long_batch(&dropped, &[&[Some(3)]]),
    ));

    let table = vs_table("REFRESH_DROP_VS", "notes_t");
    assert_text_columns(
        &mut conn,
        &format!("SELECT ID, NOTE FROM {table} ORDER BY ID"),
        &[
            [Some("1"), Some("2"), Some("3")],
            [Some("10"), Some("20"), None],
        ],
    );
    assert_text_columns(
        &mut conn,
        &format!("SELECT ID FROM {table} WHERE NOTE = 20"),
        &[[Some("2")]],
    );
    let required_absent = query_error(
        &mut conn,
        &format!("SELECT ID, REQUIRED_MARKER FROM {table}"),
    );
    assert!(
        required_absent.to_lowercase().contains("required_marker"),
        "the dropped required column fails on the file written after the drop: \
         {required_absent}"
    );

    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_DROP_VS REFRESH");
    let declared: Vec<String> = declared_types(&mut conn, "REFRESH_DROP_VS", "notes_t")
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(declared, ["ID"], "REFRESH removes the dropped columns");
}

/// Scenario: A declared required column that the current schema marks optional fails the query
#[test]
fn iceberg_column_made_optional_after_refresh_fails_until_refresh() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-optional");
    let fields = [long_field(1, "id", true), long_field(2, "qty", true)];
    rt.block_on(fresh_table(
        &catalog,
        NS_OPTIONAL,
        "qty_t",
        &fields,
        vec![long_batch(&fields, &[&[Some(1)], &[Some(5)]])],
    ));
    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_OPTIONAL_VS", NS_OPTIONAL);
    let relaxed = [long_field(1, "id", true), long_field(2, "qty", false)];
    rt.block_on(evolve_schema(&catalog, NS_OPTIONAL, "qty_t", |id| {
        schema_of(id, &relaxed)
    }));
    rt.block_on(append_file(
        &catalog,
        NS_OPTIONAL,
        "qty_t",
        long_batch(&relaxed, &[&[Some(2)], &[None]]),
    ));

    let table = vs_table("REFRESH_OPTIONAL_VS", "qty_t");
    let is_null = format!("SELECT ID FROM {table} WHERE QTY IS NULL");
    for sql in [is_null.clone(), format!("SELECT ID FROM {table}")] {
        assert_query_fails(
            &mut conn,
            &sql,
            &[
                "'QTY'",
                "'QTY_T'",
                "non-nullable",
                "ALTER VIRTUAL SCHEMA ... REFRESH",
            ],
        );
    }

    conn.execute("ALTER VIRTUAL SCHEMA REFRESH_OPTIONAL_VS REFRESH");
    assert_text_columns(&mut conn, &is_null, &[[Some("2")]]);
}

/// Scenario: A filter column resolves through its declared field id
#[test]
fn filter_on_rename_swapped_iceberg_columns_prunes_by_declared_field_id() {
    stack();
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-swap");
    let fields = [long_field(1, "a", false), long_field(2, "b", false)];
    rt.block_on(fresh_table(
        &catalog,
        NS_SWAP,
        "swap_t",
        &fields,
        vec![
            long_batch(&fields, &[&[Some(7)], &[Some(100)]]),
            long_batch(&fields, &[&[Some(100)], &[Some(7)]]),
        ],
    ));
    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, "REFRESH_SWAP_VS", NS_SWAP);
    let table = vs_table("REFRESH_SWAP_VS", "swap_t");
    let on_a = format!("SELECT A, B FROM {table} WHERE A = 7");
    assert_text_columns(
        &mut conn,
        &format!("SELECT A, B FROM {table} WHERE 7 = A"),
        &[[Some("7")], [Some("100")]],
    );

    let swapped = [long_field(1, "b", false), long_field(2, "a", false)];
    rt.block_on(evolve_schema(&catalog, NS_SWAP, "swap_t", |id| {
        schema_of(id, &swapped)
    }));

    assert_text_columns(&mut conn, &on_a, &[[Some("7")], [Some("100")]]);
    let planned = isolated_pushdown_statement(&mut conn, &on_a);
    assert_eq!(
        planned.matches(".parquet").count(),
        1,
        "pruning reads field id 1's bounds and keeps only the file holding A = 7: {planned}"
    );
}

/// `nn_t` with required `id` and optional `score`, and `keys_t` whose keys 4 and 5 match no `id`.
fn not_null_tables(vs_name: &str) -> ExaConn {
    let rt = runtime();
    let catalog = seed_catalog(rt, "refresh-not-null");
    let fields = [long_field(1, "id", true), long_field(2, "score", false)];
    rt.block_on(fresh_table(
        &catalog,
        NS_NOT_NULL,
        "nn_t",
        &fields,
        vec![long_batch(
            &fields,
            &[&[Some(1), Some(2), Some(3)], &[Some(10), None, Some(30)]],
        )],
    ));
    let keys = [long_field(1, "k", false)];
    rt.block_on(fresh_table(
        &catalog,
        NS_NOT_NULL,
        "keys_t",
        &keys,
        vec![long_batch(&keys, &[&[Some(1), Some(3), Some(4), Some(5)]])],
    ));
    let mut conn = exa_conn();
    create_virtual_schema(&mut conn, vs_name, NS_NOT_NULL);
    conn
}

/// Scenario: A non-nullable declared column is reported NOT NULL to Exasol
#[test]
fn non_nullable_columns_are_declared_not_null() {
    stack();
    let vs_name = "REFRESH_NOT_NULL_VS";
    let mut conn = not_null_tables(vs_name);
    // Exasol 8 leaves COLUMN_IS_NULLABLE NULL for every virtual column, whatever the adapter declares.
    let (id, score) = if live_engine_version(&mut conn).starts_with("8.") {
        ("null", "null")
    } else {
        ("FALSE", "TRUE")
    };
    let expected = [
        ("ID".to_string(), id.to_string()),
        ("SCORE".to_string(), score.to_string()),
    ];
    for statement in [
        None,
        Some(format!("ALTER VIRTUAL SCHEMA {vs_name} REFRESH")),
        Some(format!(
            "ALTER VIRTUAL SCHEMA {vs_name} SET TABLE_INCLUDE = 'nn_t'"
        )),
    ] {
        if let Some(statement) = &statement {
            conn.execute(statement);
        }
        assert_eq!(
            column_nullability(&mut conn, vs_name, "nn_t"),
            expected,
            "after {statement:?}"
        );
    }
}

const NOT_NULL_NATIVE: &str = "REFRESH_NOT_NULL_NATIVE";

/// Scenario: A query over a NOT NULL virtual column returns the rows native Exasol returns
#[test]
fn not_null_column_queries_match_native_exasol() {
    stack();
    let vs_name = "REFRESH_NOT_NULL_PARITY_VS";
    let mut conn = not_null_tables(vs_name);
    conn.execute(&format!("CREATE SCHEMA IF NOT EXISTS {NOT_NULL_NATIVE}"));
    conn.execute(&format!(
        "CREATE OR REPLACE TABLE {NOT_NULL_NATIVE}.NN_T (ID DECIMAL(20,0) NOT NULL, SCORE DECIMAL(20,0))"
    ));
    conn.execute(&format!(
        "INSERT INTO {NOT_NULL_NATIVE}.NN_T SELECT * FROM {vs_name}.NN_T"
    ));
    conn.execute(&format!(
        "CREATE OR REPLACE TABLE {NOT_NULL_NATIVE}.KEYS_T AS SELECT * FROM {vs_name}.KEYS_T"
    ));
    let queries = [
        "SELECT ID FROM {T}.NN_T WHERE ID IS NULL",
        "SELECT ID FROM {T}.NN_T WHERE ID IS NOT NULL",
        "SELECT COUNT(ID) FROM {T}.NN_T",
        "SELECT COUNT(r.ID) FROM {T}.KEYS_T l LEFT JOIN {T}.NN_T r ON l.K = r.ID",
        "SELECT l.K FROM {T}.KEYS_T l LEFT JOIN {T}.NN_T r ON l.K = r.ID WHERE r.ID IS NULL",
    ];
    let failures = case_failures(&queries, exa_conn, |conn, query| {
        // Exasol rewrites no pushdown from the declaration, so the predicate reaches the scan.
        let path = match query.contains("IS NOT NULL") {
            true => PathCheck::Has(r#"(\"ID\" IS NOT NULL)"#),
            false => PathCheck::Unchecked,
        };
        native_copy_mismatch(conn, vs_name, NOT_NULL_NATIVE, query, path, Expect::Rows)
    });
    assert!(failures.is_empty(), "{failures:#?}");
}
