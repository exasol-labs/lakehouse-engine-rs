//! `EXPORT ... INTO SCRIPT` through a CONNECTION that sets `permission_check`: the live Lakekeeper
//! grants of the exporting user's mapped principal decide each write.

use std::sync::OnceLock;

use super::export_write::{FAILING_SOURCE, SOURCE_ROWS, SOURCE_SCHEMA, SOURCE_TABLE, sources};
use super::{
    CHECKER, ExasolUser, LAKEKEEPER_CATALOG_URI_INTERNAL, Scope, WAREHOUSE_AUTHZ,
    assert_no_secret_or_token, authz_fixture, connect_as, grant, grant_only, mapped_principal,
    permission_password, recreate_users, uninspecting_password,
};
use crate::common::e2e_harness::{
    EXPORT_SCRIPT_NAME, ExportRoute, NO_SECRETS, SCHEMA_NAME, SOURCE_READ_ERROR,
    assert_refused_before_reading, exa_conn, export_error, exported_rows, run_namespace,
};
use crate::common::exasol_ws::ExaConn;
use crate::common::lakekeeper::{lakekeeper_connection_password, table_metadata};
use crate::common::lakekeeper_authz::{AUTHZ_NAMESPACE, TABLE_ALPHA, TABLE_BETA};
use crate::common::stack::{CatalogConnectionPassword, build_create_connection_sql};
use crate::common::table_state::{EXPORT_ID, snapshot_ids, summary_values};

const EXPORTER: ExasolUser = ("LK_PERM_EXPORTER", "LkPermExporter2026x");
const CONN: &str = "LK_PERM_EXPORT_CREDS";
const CONN_UNCHECKED: &str = "LK_PERM_EXPORT_UNCHECKED_CREDS";
const CONN_UNINSPECTING: &str = "LK_PERM_EXPORT_UNINSPECTING_CREDS";
const CONN_NAMESPACE_MANAGER: &str = "LK_PERM_EXPORT_NAMESPACE_MANAGER_CREDS";
const IN_NAMESPACE: Scope = Scope::Namespace(AUTHZ_NAMESPACE);

fn setup() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        authz_fixture();
        sources();
        let mut sys = exa_conn();
        recreate_users(&mut sys, &[EXPORTER]);
        let user = EXPORTER.0;
        let script = format!("{SCHEMA_NAME}.{EXPORT_SCRIPT_NAME}");
        sys.execute(&format!("GRANT EXPORT TO {user}"));
        sys.execute(&format!("GRANT EXECUTE ON SCRIPT {script} TO {user}"));
        sys.execute(&format!("GRANT SELECT ON SCHEMA {SOURCE_SCHEMA} TO {user}"));
        let namespace_manager = CatalogConnectionPassword {
            client_id: Some(CHECKER.client_id.to_string()),
            client_secret: Some(CHECKER.client_secret.to_string()),
            ..permission_password()
        };
        for (conn, password) in [
            (CONN, permission_password()),
            (CONN_UNINSPECTING, uninspecting_password()),
            (CONN_NAMESPACE_MANAGER, namespace_manager),
        ] {
            sys.execute(&build_create_connection_sql(
                conn,
                LAKEKEEPER_CATALOG_URI_INTERNAL,
                &password,
            ));
            sys.execute(&format!(
                "GRANT ACCESS ON CONNECTION {conn} FOR SCRIPT {script} TO {user}"
            ));
        }
    });
}

fn export(connection: &'static str, source: &str, table: &str, options: &str) -> String {
    let route = ExportRoute {
        script_schema: SCHEMA_NAME,
        connection,
    };
    route.export(source, table, options)
}

/// A table of this run in the `authz` namespace, which outlives the run.
fn authz_table(purpose: &str) -> String {
    format!("{AUTHZ_NAMESPACE}.{}", run_namespace(purpose))
}

fn exported(table: &str, options: &str) -> i64 {
    exported_rows(
        &mut connect_as(EXPORTER),
        &export(CONN, SOURCE_TABLE, table, options),
    )
}

/// Asserts that the exporter's export into `table` fails before it reads the source, with and
/// without `SINGLE_COMMIT`, naming the user, the principal, and `fragments`.
#[track_caller]
fn assert_denied(table: &str, fragments: &[&str]) {
    let principal = mapped_principal(EXPORTER);
    let mut named = vec!["Exasol user 'LK_PERM_EXPORTER'", principal.as_str()];
    named.extend(fragments);
    for options in ["", "SINGLE_COMMIT = 'true'"] {
        let error = assert_refused_before_reading(
            options,
            &mut connect_as(EXPORTER),
            &export(CONN, &FAILING_SOURCE, table, options),
            &named,
            NO_SECRETS,
        );
        assert_no_secret_or_token(&error);
    }
}

fn metadata(table: &str) -> Option<serde_json::Value> {
    table_metadata(WAREHOUSE_AUTHZ, table)
}

/// Scenario: Appending needs the commit action on the table
/// Scenario: Creating a table needs the create_table action on its namespace
#[test]
fn export_creates_and_appends_only_with_the_grant_for_each() {
    setup();
    let table = authz_table("perm_table");

    grant_only(EXPORTER, &[grant(IN_NAMESPACE, "select")]);
    assert_denied(
        &table,
        &[
            &format!("may not create table {table}"),
            "denies create_table on namespace authz",
        ],
    );
    assert!(
        metadata(&table).is_none(),
        "a refused export creates nothing"
    );

    grant_only(EXPORTER, &[grant(IN_NAMESPACE, "create")]);
    assert_eq!(exported(&table, "WRITERS_PER_NODE = '4'"), SOURCE_ROWS);
    let created = snapshot_ids(&metadata(&table).expect("the export creates the table"));
    assert_eq!(created.len(), 4, "every writer passes the check");
    assert_denied(
        &table,
        &[
            &format!("may not append to table {table}"),
            &format!("denies commit on table {table}"),
        ],
    );
    assert_eq!(snapshot_ids(&metadata(&table).unwrap()), created);

    grant_only(EXPORTER, &[grant(IN_NAMESPACE, "modify")]);
    assert_eq!(exported(&table, ""), SOURCE_ROWS);
    assert_eq!(snapshot_ids(&metadata(&table).unwrap()).len(), 5);
}

/// Scenario: Appending needs the commit action on the table
/// Scenario: Creating a table needs the create_table action on its namespace
#[test]
fn export_passes_the_check_with_a_grant_at_any_level() {
    setup();
    let fixture = authz_fixture();
    // The identity that asks manages the grants of the namespace only.
    let manager = [
        grant(Scope::Warehouse, "create"),
        grant(IN_NAMESPACE, "select"),
        grant(IN_NAMESPACE, "manage_grants"),
    ];
    fixture.set_assignments(&CHECKER, &manager);
    let existing = format!("{AUTHZ_NAMESPACE}.{TABLE_ALPHA}");
    let new = authz_table("perm_levels");

    for (granted, table) in [
        (grant(Scope::Table(TABLE_ALPHA), "modify"), &existing),
        (grant(IN_NAMESPACE, "modify"), &existing),
        (grant(Scope::Warehouse, "modify"), &existing),
        (grant(IN_NAMESPACE, "create"), &new),
        (grant(Scope::Warehouse, "create"), &new),
    ] {
        grant_only(EXPORTER, &[granted]);
        for connection in [CONN, CONN_NAMESPACE_MANAGER] {
            let sql = export(connection, &FAILING_SOURCE, table, "");
            let error = export_error(&mut connect_as(EXPORTER), &sql, NO_SECRETS);
            assert!(
                error.contains(SOURCE_READ_ERROR),
                "{connection}, {} into {table}: the export must reach the source: {error}",
                granted.relation
            );
        }
    }
    fixture.set_assignments(&CHECKER, &[]);
}

/// Scenario: Creating a namespace needs the create_namespace action on the warehouse
#[test]
fn export_creates_a_namespace_only_with_a_warehouse_grant() {
    setup();
    let namespace = run_namespace("perm_namespace");
    let nested = format!("{namespace}.inner");

    grant_only(EXPORTER, &[grant(IN_NAMESPACE, "create")]);
    // The second refusal also names the namespace, so the first created none.
    for _ in 0..2 {
        assert_denied(
            &format!("{namespace}.t"),
            &[
                &format!("may not create namespace {namespace}"),
                "denies create_namespace on the warehouse",
            ],
        );
    }

    grant_only(EXPORTER, &[grant(Scope::Warehouse, "create")]);
    for (table, options) in [
        (format!("{namespace}.t"), "WRITERS_PER_NODE = '4'"),
        (format!("{nested}.t"), "SINGLE_COMMIT = 'true'"),
    ] {
        assert_eq!(exported(&table, options), SOURCE_ROWS, "{table}");
    }
}

/// Scenario: A direct call of the writer is checked like the export
#[test]
fn export_writer_called_directly_does_not_skip_the_check() {
    setup();
    let victim = authz_table("perm_victim");
    let sys_export = ExportRoute {
        script_schema: SCHEMA_NAME,
        connection: CONN_UNCHECKED,
    };
    exa_conn().execute(&build_create_connection_sql(
        sys_export.connection,
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &lakekeeper_connection_password(WAREHOUSE_AUTHZ, false),
    ));
    let source = format!("(SELECT ID FROM {SOURCE_TABLE})");
    exported_rows(&mut exa_conn(), &sys_export.export(&source, &victim, ""));
    let before = metadata(&victim).expect("the unchecked export creates the table");
    let victims_id = summary_values(&before, EXPORT_ID).remove(0);
    let fresh = authz_table("perm_forged");
    let call = |table: &str, mode: &str, export_id: &str| {
        let spec = serde_json::json!({
            "connection": CONN,
            "table": table,
            "export_id": export_id,
            "columns": ["ID"],
            "mode": mode,
            "allow_http": true,
            "partition_by": [],
        });
        format!(
            "SELECT {SCHEMA_NAME}.{EXPORT_SCRIPT_NAME}('{spec}', CAST(1 AS DECIMAL(9,0))) FROM DUAL"
        )
    };
    let refused = |conn: &mut ExaConn, sql: &str, refusal: &str| {
        let error = export_error(conn, sql, NO_SECRETS);
        assert!(error.contains(refusal), "{sql}: {error}");
    };
    // Closes the spec's SQL literal to splice in the running statement's own ID.
    const OWN_ID: &str = "' || LPAD(TRIM(TO_CHAR(CURRENT_SESSION, 'xxxxxxxxxxxxxxxx')), 16, '0') \
                          || LPAD(TRIM(TO_CHAR(CURRENT_STATEMENT, 'xxxxxxxx')), 8, '0') \
                          || '00000000";
    const FORGED: &str = "runs as the target of EXPORT";

    // An ID of the calling statement passes the writer spec, so only Lakekeeper refuses these.
    grant_only(EXPORTER, &[]);
    for mode in ["create", "create_with_data"] {
        refused(
            &mut connect_as(EXPORTER),
            &call(&fresh, mode, OWN_ID),
            "denies create_table",
        );
    }
    assert!(metadata(&fresh).is_none());

    grant_only(EXPORTER, &[grant(IN_NAMESPACE, "create")]);
    let mut conn = connect_as(EXPORTER);
    refused(
        &mut conn,
        &call(&victim, "append", &victims_id),
        "denies commit",
    );
    for mode in ["create", "create_with_data"] {
        refused(&mut conn, &call(&victim, mode, &victims_id), FORGED);
    }
    assert_eq!(
        snapshot_ids(&metadata(&victim).unwrap()),
        snapshot_ids(&before)
    );

    // Nor does an earlier export of the same session lend its ID to an append without `modify`.
    let own = authz_table("perm_own");
    exported_rows(&mut conn, &export(CONN, &source, &own, ""));
    let created = metadata(&own).expect("the export creates the table");
    let earlier_id = summary_values(&created, EXPORT_ID).remove(0);
    refused(&mut conn, &call(&own, "create", &earlier_id), FORGED);
    assert_eq!(
        snapshot_ids(&metadata(&own).unwrap()),
        snapshot_ids(&created)
    );
}

/// Scenario: A user that user_mapping cannot map exports nothing
#[test]
fn export_refuses_a_user_that_user_mapping_cannot_map() {
    setup();
    let table = authz_table("perm_unmappable");

    // SYS falls outside the template's `LK_PERM_` branch, so it maps to an empty principal.
    assert_refused_before_reading(
        "SYS",
        &mut exa_conn(),
        &export(CONN, &FAILING_SOURCE, &table, ""),
        &["Exasol user 'SYS': 'user_mapping' cannot map it"],
        NO_SECRETS,
    );

    assert!(metadata(&table).is_none());
}

/// Scenario: A check that Lakekeeper does not answer refuses the export
#[test]
fn export_fails_when_the_connection_cannot_inspect_permissions() {
    setup();
    let fixture = authz_fixture();
    fixture.set_assignments(
        &CHECKER,
        &[
            grant(Scope::Warehouse, "create"),
            grant(IN_NAMESPACE, "manage_grants"),
        ],
    );
    let missing = format!("{}.t", run_namespace("perm_uninspected"));
    let cases = [
        (
            CONN_UNINSPECTING,
            format!("{AUTHZ_NAMESPACE}.{TABLE_BETA}"),
            "manage_grants on the warehouse or the namespace",
        ),
        // A grant on a namespace does not let the identity check a warehouse action.
        (
            CONN_NAMESPACE_MANAGER,
            missing,
            "can_read_assignments on the warehouse, such as manage_grants on the warehouse",
        ),
    ];

    for (connection, table, advice) in cases {
        let error = assert_refused_before_reading(
            connection,
            &mut connect_as(EXPORTER),
            &export(connection, &FAILING_SOURCE, &table, ""),
            &["403", "CannotInspectPermissions", advice],
            NO_SECRETS,
        );
        assert_no_secret_or_token(&error);
    }
    fixture.set_assignments(&CHECKER, &[]);
}
