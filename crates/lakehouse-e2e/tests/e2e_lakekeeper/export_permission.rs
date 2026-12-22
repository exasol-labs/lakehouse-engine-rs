//! The Lakekeeper permission check of `EXPORT ... INTO SCRIPT`: grants on the principal that
//! `user_mapping` maps the exporting Exasol user to decide each export.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use serde_json::{Value, json};

use super::export_write::{FAILING_SOURCE, SOURCE_SCHEMA, SOURCE_TABLE, sources};
use super::{
    ExasolUser, LAKEKEEPER_CATALOG_URI_INTERNAL, assert_no_secret_or_token, authz_fixture,
    connect_as, grant, grant_only, mapped_principal, permission_password, recreate_users,
    uninspecting_password,
};
use crate::common::e2e_harness::{
    EXPORT_SCRIPT_NAME, ExportRoute, SCHEMA_NAME, assert_refused_before_reading, exa_conn,
    exported_rows, query_error, run_namespace,
};
use crate::common::lakekeeper::{WAREHOUSE_AUTHZ, table_metadata};
use crate::common::lakekeeper_authz::{
    AUTHZ_NAMESPACE, Scope, TABLE_ALPHA, TABLE_BETA, namespace_exists,
};
use crate::common::stack::build_create_connection_sql;
use crate::common::table_state::{EXPORT_ID, snapshot_ids, summary_values};

const CONNECTION: &str = "LK_PERM_EXPORT_CREDS";
const UNINSPECTING: &str = "LK_PERM_EXPORT_UNINSPECTING_CREDS";
const APPENDER: ExasolUser = ("LK_PERM_EXPAPPEND", "LkPermExpAppend2026x");
const TABLE_CREATOR: ExasolUser = ("LK_PERM_EXPTABLE", "LkPermExpTable2026x");
const NAMESPACE_CREATOR: ExasolUser = ("LK_PERM_EXPNAMESPACE", "LkPermExpNamespace2026x");
const READER: ExasolUser = ("LK_PERM_EXPREADER", "LkPermExpReader2026x");
const USERS: [ExasolUser; 4] = [APPENDER, TABLE_CREATOR, NAMESPACE_CREATOR, READER];

/// Each user holds every Exasol privilege of an export, so only Lakekeeper tells them apart.
fn exporters() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        sources();
        authz_fixture();
        let mut sys = exa_conn();
        recreate_users(&mut sys, &USERS);
        let script = format!("{SCHEMA_NAME}.{EXPORT_SCRIPT_NAME}");
        for (connection, password) in [
            (CONNECTION, permission_password()),
            (UNINSPECTING, uninspecting_password()),
        ] {
            sys.execute(&build_create_connection_sql(
                connection,
                LAKEKEEPER_CATALOG_URI_INTERNAL,
                &password,
            ));
            for (user, _) in USERS {
                sys.execute(&format!(
                    "GRANT ACCESS ON CONNECTION {connection} FOR SCRIPT {script} TO {user}"
                ));
            }
        }
        for (user, _) in USERS {
            sys.execute(&format!("GRANT EXPORT TO {user}"));
            sys.execute(&format!("GRANT EXECUTE ON SCRIPT {script} TO {user}"));
            sys.execute(&format!("GRANT SELECT ON SCHEMA {SOURCE_SCHEMA} TO {user}"));
        }
    });
    grant_only(APPENDER, &[grant(Scope::Table(TABLE_ALPHA), "modify")]);
    grant_only(
        TABLE_CREATOR,
        &[grant(Scope::Namespace(AUTHZ_NAMESPACE), "create")],
    );
    grant_only(NAMESPACE_CREATOR, &[grant(Scope::Warehouse, "create")]);
    grant_only(READER, &[grant(Scope::Warehouse, "select")]);
}

fn export_through(connection: &'static str, source: &str, table: &str, options: &str) -> String {
    ExportRoute {
        script_schema: SCHEMA_NAME,
        connection,
    }
    .export(source, table, options)
}

fn export(source: &str, table: &str, options: &str) -> String {
    export_through(CONNECTION, source, table, options)
}

/// Ten rows for the one `id` column of the fixture tables.
fn ten_ids() -> String {
    format!("(SELECT CAST(ID AS DECIMAL(18,0)) AS \"id\" FROM {SOURCE_TABLE} WHERE ID <= 10)")
}

fn alpha() -> String {
    format!("{AUTHZ_NAMESPACE}.{TABLE_ALPHA}")
}

/// A table name in the granted namespace that no other run or test uses.
fn new_authz_table(purpose: &str) -> String {
    format!("{AUTHZ_NAMESPACE}.{}", run_namespace(purpose))
}

fn metadata(table: &str) -> Option<Value> {
    table_metadata(WAREHOUSE_AUTHZ, table)
}

fn snapshots_of(table: &str) -> Option<BTreeSet<String>> {
    metadata(table).map(|metadata| snapshot_ids(&metadata))
}

/// Asserts that `user`'s export into `table` fails before it reads a row, with a denial that names
/// the user, the principal, `target`, and the Lakekeeper `action`.
#[track_caller]
fn assert_denied(user: ExasolUser, table: &str, options: &str, target: &str, action: &str) {
    let message = assert_refused_before_reading(
        &format!("{} into {table} {options}", user.0),
        &mut connect_as(user),
        &export(&FAILING_SOURCE, table, options),
        &[
            &format!("Exasol user '{}'", user.0),
            &mapped_principal(user),
            target,
            &format!("denies {action} on"),
        ],
        &[permission_password().secret_key],
    );
    assert_no_secret_or_token(&message);
}

/// Scenario: An append needs the Lakekeeper commit action on the table
#[test]
fn an_append_needs_commit_on_the_table() {
    exporters();
    let (table, target) = (alpha(), format!("append to table {}", alpha()));
    let before = snapshots_of(&table).expect("the fixture table exists");

    for user in [TABLE_CREATOR, READER] {
        for options in ["", "SINGLE_COMMIT = 'true'"] {
            assert_denied(user, &table, options, &target, "commit");
        }
    }
    assert_eq!(snapshots_of(&table).as_ref(), Some(&before));

    let append = export(&ten_ids(), &table, "SINGLE_COMMIT = 'true'");
    assert_eq!(exported_rows(&mut connect_as(APPENDER), &append), 10);
    let after = snapshots_of(&table).unwrap();
    assert_eq!(after.len(), before.len() + 1);

    grant_only(APPENDER, &[]);
    assert_denied(APPENDER, &table, "", &target, "commit");
    assert_eq!(snapshots_of(&table), Some(after));
}

/// Scenario: Creating a table needs the Lakekeeper create_table action on the namespace
#[test]
fn a_new_table_needs_create_table_on_the_namespace() {
    exporters();
    let target = format!("create a table in namespace {AUTHZ_NAMESPACE}");
    for (case, options) in [
        ("parallel", "WRITERS_PER_NODE = '2'"),
        ("single", "SINGLE_COMMIT = 'true'"),
    ] {
        let table = new_authz_table(&format!("perm_{case}"));

        for user in [APPENDER, READER] {
            assert_denied(user, &table, options, &target, "create_table");
        }
        assert_eq!(snapshots_of(&table), None, "{case}");

        assert_eq!(
            exported_rows(
                &mut connect_as(TABLE_CREATOR),
                &export(SOURCE_TABLE, &table, options)
            ),
            1_000,
            "{case}"
        );
        let created = snapshots_of(&table);
        assert!(created.is_some(), "{case}");
        let append = format!("append to table {table}");
        assert_denied(TABLE_CREATOR, &table, "", &append, "commit");
        assert_eq!(snapshots_of(&table), created, "{case}");
    }
}

/// Scenario: Creating a namespace needs the Lakekeeper create_namespace action on the warehouse
#[test]
fn a_new_namespace_needs_create_namespace_on_the_warehouse() {
    exporters();
    let namespace = run_namespace("perm_namespace");
    let nested = format!("{AUTHZ_NAMESPACE}.{}", run_namespace("perm_nested"));
    let target = format!("create a namespace in warehouse {WAREHOUSE_AUTHZ}");

    for namespace in [&namespace, &nested] {
        let table = format!("{namespace}.t");
        for user in [TABLE_CREATOR, READER] {
            assert_denied(user, &table, "", &target, "create_namespace");
        }
        assert!(!namespace_exists(authz_fixture(), namespace), "{namespace}");

        assert_eq!(
            exported_rows(
                &mut connect_as(NAMESPACE_CREATOR),
                &export(SOURCE_TABLE, &table, "")
            ),
            1_000,
            "{namespace}"
        );
    }
}

/// A direct call of the writer with a spec of the caller's own, for one row.
fn forged_writer_call(table: &str, mode: &str, export_key: &str) -> String {
    let spec = json!({
        "connection": CONNECTION,
        "table": table,
        "export_key": export_key,
        "columns": ["id"],
        "mode": mode,
        "allow_http": true,
        "partition_by": [],
    });
    format!(
        "SELECT {SCHEMA_NAME}.{EXPORT_SCRIPT_NAME}('{spec}', CAST(1 AS DECIMAL(18,0))) FROM DUAL"
    )
}

/// Scenario: A direct call of the writer does not skip the permission check
#[test]
fn a_direct_writer_call_is_checked_too() {
    exporters();
    let key = "0".repeat(32);
    let missing = new_authz_table("perm_forged");
    let before = snapshots_of(&alpha());

    for (table, mode, action) in [
        (alpha(), "append", "commit"),
        (missing.clone(), "create", "create_table"),
        (missing.clone(), "create_with_data", "create_table"),
    ] {
        let error = query_error(
            &mut connect_as(READER),
            &forged_writer_call(&table, mode, &key),
        );
        assert!(
            error.contains(&format!("denies {action} on")) && error.contains(READER.0),
            "{mode}: {error}"
        );
    }
    assert_eq!(snapshots_of(&alpha()), before);
    assert_eq!(snapshots_of(&missing), None);

    // Neither the public export ID of another user's table nor the key of the user's own earlier
    // statement lets a user who may only create tables append to one.
    let exported = new_authz_table("perm_exported");
    exported_rows(
        &mut connect_as(NAMESPACE_CREATOR),
        &export(&ten_ids(), &exported, "SINGLE_COMMIT = 'true'"),
    );
    let export_id = summary_values(&metadata(&exported).unwrap(), EXPORT_ID).remove(0);
    let own = new_authz_table("perm_own");
    let mut creator = connect_as(TABLE_CREATOR);
    creator.execute(&forged_writer_call(&own, "create", &key));

    for (table, export_key) in [(exported, export_id), (own, key)] {
        let created = snapshots_of(&table);
        assert_eq!(created.as_ref().map(BTreeSet::len), Some(1), "{table}");
        for (mode, refusal) in [
            ("create", "was created by another statement"),
            ("create_with_data", "already exists"),
        ] {
            let error = query_error(&mut creator, &forged_writer_call(&table, mode, &export_key));
            assert!(error.contains(refusal), "{mode} {table}: {error}");
            assert_eq!(snapshots_of(&table), created, "{mode} {table}");
        }
    }
}

/// Scenario: An export whose permission check cannot be made is refused
#[test]
fn an_export_without_a_decision_is_refused() {
    exporters();
    let beta = format!("{AUTHZ_NAMESPACE}.{TABLE_BETA}");
    let before = snapshots_of(&beta);
    for (case, conn, connection, fragment) in [
        (
            "the CONNECTION's identity manages no grant",
            &mut connect_as(APPENDER),
            UNINSPECTING,
            "can_read_assignments",
        ),
        (
            "a user the template maps to nothing",
            &mut exa_conn(),
            CONNECTION,
            "Exasol user 'SYS': 'user_mapping' cannot map it",
        ),
    ] {
        let message = assert_refused_before_reading(
            case,
            conn,
            &export_through(connection, &FAILING_SOURCE, &beta, ""),
            &[fragment],
            &[permission_password().secret_key],
        );
        assert_no_secret_or_token(&message);
    }
    assert_eq!(snapshots_of(&beta), before);
}
