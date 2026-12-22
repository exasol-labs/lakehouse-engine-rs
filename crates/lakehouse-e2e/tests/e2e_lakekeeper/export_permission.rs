//! `EXPORT ... INTO SCRIPT` through CONNECTIONs that set `permission_check = 'LAKEKEEPER'`. The
//! CONNECTION's operator owns every table, and each test sets the grants of the exporting users.

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::export_write::{FAILING_SOURCE, SOURCE_ROWS, SOURCE_SCHEMA, SOURCE_TABLE, sources};
use super::{
    ExasolUser, LAKEKEEPER_CATALOG_URI_INTERNAL, authz_fixture, connect_as, grant, grant_only,
    mapped_principal, permission_password, recreate_users, with_unassumable_role,
};
use crate::common::e2e_harness::{
    EXPORT_SCRIPT_NAME, ExportRoute, SCHEMA_NAME, VsProps, assert_holds_rows,
    assert_refused_before_reading, create_virtual_schema_with_password, exa_conn, export_error,
    exported_rows, run_namespace,
};
use crate::common::exasol_ws::ExaConn;
use crate::common::lakekeeper::{
    WAREHOUSE_AUTHZ, lakekeeper_connection_password, namespace_exists, table_metadata,
};
use crate::common::lakekeeper_authz::{CHECKER, OPERATOR, Scope};
use crate::common::lakekeeper_generic::ensure_namespace;
use crate::common::stack::{CatalogConnectionPassword, build_create_connection_sql};
use crate::common::table_state::{EXPORT_ID, assert_one_new_export, snapshots};

const WRITER: ExasolUser = ("LK_PERM_EXPWRITER", "LkPermExpWriter2026x");
const OTHER: ExasolUser = ("LK_PERM_EXPOTHER", "LkPermExpOther2026x");
/// No test grants its principal anything, so Lakekeeper never sees it.
const UNSEEN: ExasolUser = ("LK_PERM_EXPUNSEEN", "LkPermExpUnseen2026x");
const EXPORTERS: [ExasolUser; 3] = [WRITER, OTHER, UNSEEN];

const CHECKED: ExportRoute = through("LK_PERM_EXPORT_CREDS");
/// The same warehouse without the check.
const UNCHECKED: ExportRoute = through("LK_PERM_EXPORT_UNCHECKED_CREDS");
/// Logs in as `CHECKER`, whose grants a test sets.
const LIMITED: ExportRoute = through("LK_PERM_EXPORT_LIMITED_CREDS");
/// Assumes a role at a closed port, so a statement that reaches AWS STS fails naming it.
const UNASSUMABLE: ExportRoute = through("LK_PERM_EXPORT_UNASSUMABLE_CREDS");

const SINGLE_COMMIT: &str = "SINGLE_COMMIT = 'true'";
const VIEW_SCHEMA: &str = "LK_PERM_EXPORT_VIEWS";
/// The least time the delaying script takes. Its clock counts whole seconds, so it waits one more.
const DELAY_SECONDS: u32 = 10;

const fn through(connection: &'static str) -> ExportRoute {
    ExportRoute {
        script_schema: SCHEMA_NAME,
        connection,
    }
}

fn setup() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        authz_fixture();
        sources();
        let mut sys = exa_conn();
        sys.execute(&format!("DROP SCHEMA IF EXISTS {VIEW_SCHEMA} CASCADE"));
        recreate_users(&mut sys, &EXPORTERS);
        let unchecked = lakekeeper_connection_password(WAREHOUSE_AUTHZ, false);
        let limited = CatalogConnectionPassword {
            client_id: Some(CHECKER.client_id.to_string()),
            client_secret: Some(CHECKER.client_secret.to_string()),
            ..permission_password()
        };
        let script = format!("{SCHEMA_NAME}.{EXPORT_SCRIPT_NAME}");
        let users = EXPORTERS.map(|(user, _)| user).join(", ");
        for (route, password) in [
            (CHECKED, permission_password()),
            (UNCHECKED, unchecked),
            (LIMITED, limited),
            (UNASSUMABLE, with_unassumable_role(permission_password())),
        ] {
            let connection = route.connection;
            sys.execute(&build_create_connection_sql(
                connection,
                LAKEKEEPER_CATALOG_URI_INTERNAL,
                &password,
            ));
            sys.execute(&format!(
                "GRANT ACCESS ON CONNECTION {connection} FOR SCRIPT {script} TO {users}"
            ));
        }
        for privilege in [
            "EXPORT".to_string(),
            format!("EXECUTE ON SCRIPT {script}"),
            format!("SELECT ON SCHEMA {SOURCE_SCHEMA}"),
        ] {
            sys.execute(&format!("GRANT {privilege} TO {users}"));
        }
        sys.execute(&format!("GRANT CREATE SCHEMA, CREATE VIEW TO {}", WRITER.0));
        sys.execute(&format!(
            "CREATE OR REPLACE LUA SCALAR SCRIPT {SOURCE_SCHEMA}.DELAYED(ID DECIMAL(9,0)) \
             RETURNS DECIMAL(9,0) AS\n\
             function run(ctx)\n\
             \tlocal deadline = os.time() + {DELAY_SECONDS} + 1\n\
             \twhile os.time() < deadline do end\n\
             \treturn ctx.ID\n\
             end\n"
        ));
        sys.execute(&format!(
            "GRANT EXECUTE ON SCRIPT {SOURCE_SCHEMA}.DELAYED TO {users}"
        ));
    });
}

/// A new namespace of the authz warehouse.
fn new_namespace(purpose: &str) -> String {
    let namespace = run_namespace(purpose);
    ensure_namespace(WAREHOUSE_AUTHZ, &[&namespace]);
    namespace
}

fn metadata(table: &str) -> Option<Value> {
    table_metadata(WAREHOUSE_AUTHZ, table)
}

/// Creates `table` through the CONNECTION without the check and returns its metadata.
fn existing_table(table: &str) -> Value {
    exported_rows(&mut exa_conn(), &UNCHECKED.export(SOURCE_TABLE, table, ""));
    metadata(table).unwrap_or_else(|| panic!("the catalog must hold {table}"))
}

#[track_caller]
fn assert_unchanged(case: &str, table: &str, before: &Option<Value>) {
    let count = |metadata: &Option<Value>| metadata.as_ref().map(|m| snapshots(m).len());
    assert_eq!(
        count(&metadata(table)),
        count(before),
        "{case}: the snapshot count of {table}, None when it does not exist"
    );
}

/// The values no export error may carry.
fn secrets() -> Vec<String> {
    let password = permission_password();
    vec![
        OPERATOR.client_secret.to_string(),
        CHECKER.client_secret.to_string(),
        password.access_key,
        password.secret_key,
        "eyJ".to_string(),
    ]
}

/// Runs the export `sql` as `user`, which must fail before it reads the source, naming the user,
/// the principal, and `lacked`, an action and its target.
#[track_caller]
fn assert_lacks(user: ExasolUser, sql: &str, lacked: &str) {
    assert_refused_before_reading(
        lacked,
        &mut connect_as(user),
        sql,
        &[
            &format!("Exasol user '{}'", user.0),
            &format!("the Lakekeeper principal '{}'", mapped_principal(user)),
            &format!("lacks the action {lacked}"),
        ],
        &secrets(),
    );
}

/// Scenario: An export into an existing table needs commit on that table
#[test]
fn export_permission_append_needs_commit() {
    setup();
    let namespace = new_namespace("perm_append");
    let table = format!("{namespace}.t");
    let elsewhere = format!("{namespace}.elsewhere");
    let mut before = existing_table(&table);
    existing_table(&elsewhere);
    grant_only(WRITER, &[grant(Scope::Table(&table), "modify")]);
    grant_only(
        OTHER,
        &[
            grant(Scope::Table(&elsewhere), "modify"),
            grant(Scope::Table(&table), "select"),
        ],
    );

    for options in ["", SINGLE_COMMIT] {
        for user in [OTHER, UNSEEN] {
            let sql = CHECKED.export(&FAILING_SOURCE, &table, options);
            assert_lacks(user, &sql, &format!("commit on table {table}"));
            assert_unchanged(user.0, &table, &Some(before.clone()));
        }
        let sql = CHECKED.export(SOURCE_TABLE, &table, options);
        assert_eq!(exported_rows(&mut connect_as(WRITER), &sql), SOURCE_ROWS);
        let after = metadata(&table).unwrap();
        let [added] = assert_one_new_export(options, &before, &after, 1)[..] else {
            unreachable!("one new snapshot was asserted");
        };
        assert_eq!(
            added["summary"]["added-records"],
            SOURCE_ROWS.to_string(),
            "{options}"
        );
        before = after;
    }
}

/// Scenario: An export into a new table needs create_table on its namespace
#[test]
fn export_permission_new_table_needs_create_table() {
    setup();
    let namespace = new_namespace("perm_new_table");
    let on_namespace = Scope::Namespace(&namespace);
    grant_only(WRITER, &[grant(on_namespace, "create")]);
    grant_only(OTHER, &[grant(on_namespace, "modify")]);
    let vs = "LK_EXPORT_PERM_NEW_TABLE";
    let cases = [
        ("parallel", "WRITERS_PER_NODE = '4'"),
        ("single", SINGLE_COMMIT),
    ];

    for (name, options) in cases {
        let table = format!("{namespace}.{name}");
        let failing = CHECKED.export(&FAILING_SOURCE, &table, options);

        assert_lacks(
            OTHER,
            &failing,
            &format!("create_table on namespace {namespace}"),
        );
        assert_unchanged(name, &table, &None);
        let sql = CHECKED.export(SOURCE_TABLE, &table, options);
        assert_eq!(exported_rows(&mut connect_as(WRITER), &sql), SOURCE_ROWS);
        assert_lacks(WRITER, &failing, &format!("commit on table {table}"));
    }
    create_virtual_schema_with_password(
        &mut exa_conn(),
        &VsProps::new(vs, &namespace).with_catalog_conn_name("LK_PERM_EXPORT_READ_CREDS"),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &lakekeeper_connection_password(WAREHOUSE_AUTHZ, false),
    );
    for (name, _) in cases {
        assert_holds_rows(
            &mut exa_conn(),
            &format!("{vs}.{}", name.to_uppercase()),
            &format!("SELECT ID, LABEL FROM {SOURCE_TABLE}"),
            SOURCE_ROWS,
        );
    }
}

/// Scenario: An export that creates a namespace needs create_namespace on the nearest existing parent
#[test]
fn export_permission_new_namespace_needs_create_namespace_on_the_nearest_parent() {
    setup();
    let parent = new_namespace("perm_parent");
    let nested = format!("{parent}.b.c.t");
    let top = run_namespace("perm_top");
    let top_table = format!("{top}.t");
    grant_only(WRITER, &[grant(Scope::Namespace(&parent), "create")]);
    grant_only(OTHER, &[grant(Scope::Warehouse, "create")]);

    let sql = CHECKED.export(SOURCE_TABLE, &nested, "");
    assert_eq!(exported_rows(&mut connect_as(WRITER), &sql), SOURCE_ROWS);
    assert!(
        metadata(&nested).is_some(),
        "the catalog must hold {nested}"
    );
    assert_lacks(
        WRITER,
        &CHECKED.export(&FAILING_SOURCE, &top_table, ""),
        &format!("create_namespace on warehouse {WAREHOUSE_AUTHZ}"),
    );
    assert!(!namespace_exists(WAREHOUSE_AUTHZ, &top));

    let sql = CHECKED.export(SOURCE_TABLE, &top_table, "");
    assert_eq!(exported_rows(&mut connect_as(OTHER), &sql), SOURCE_ROWS);
    grant_only(OTHER, &[]);
}

/// Scenario: A refused export writes nothing and names the user, the target, and the missing action
#[test]
fn export_permission_refusal_writes_nothing() {
    setup();
    let namespace = new_namespace("perm_refused");
    let existing = format!("{namespace}.existing");
    let new_table = format!("{namespace}.new_table");
    let child = format!("{namespace}.child");
    let in_child = format!("{child}.t");
    let before = Some(existing_table(&existing));
    grant_only(
        WRITER,
        &[
            grant(Scope::Namespace(&namespace), "create"),
            grant(Scope::Namespace(&namespace), "modify"),
        ],
    );
    grant_only(OTHER, &[]);
    let mut owner = connect_as(WRITER);
    owner.execute(&format!("CREATE SCHEMA {VIEW_SCHEMA}"));
    owner.execute(&format!(
        "CREATE VIEW {VIEW_SCHEMA}.SRC AS SELECT * FROM {SOURCE_TABLE}"
    ));
    owner.execute(&format!(
        "GRANT SELECT ON SCHEMA {VIEW_SCHEMA} TO {}",
        OTHER.0
    ));
    let empty = format!("(SELECT ID FROM {SOURCE_TABLE} WHERE ID < 0)");
    let view = format!("{VIEW_SCHEMA}.SRC");
    let targets = [
        (&existing, format!("commit on table {existing}")),
        (&new_table, format!("create_table on namespace {namespace}")),
        (
            &in_child,
            format!("create_namespace on namespace {namespace}"),
        ),
    ];

    for (table, lacked) in &targets {
        for (source, options) in [
            (FAILING_SOURCE.as_str(), ""),
            (FAILING_SOURCE.as_str(), SINGLE_COMMIT),
            (&empty, ""),
            (&view, ""),
        ] {
            assert_lacks(OTHER, &CHECKED.export(source, table, options), lacked);
        }
    }
    assert_unchanged("existing table", &existing, &before);
    assert_unchanged("new table", &new_table, &None);
    assert!(!namespace_exists(WAREHOUSE_AUTHZ, &child));
    assert_eq!(
        exported_rows(&mut owner, &CHECKED.export(&view, &existing, "")),
        SOURCE_ROWS,
        "the view's owner holds the grants that the refused user lacks"
    );
}

/// Scenario: A direct call with a writer spec that no export generated is refused
#[test]
fn export_permission_refuses_a_handwritten_writer_spec() {
    setup();
    let namespace = new_namespace("perm_handwritten");
    let existing = format!("{namespace}.existing");
    let new_table = format!("{namespace}.new_table");
    let before = existing_table(&existing);
    let shown_id = before["properties"][EXPORT_ID]
        .as_str()
        .expect("the export tags the table it creates");
    grant_only(WRITER, &[grant(Scope::Namespace(&namespace), "create")]);
    let mut conn = connect_as(WRITER);

    for (table, mode, export_id) in [
        (&existing, "append", "00ff"),
        (&existing, "create", shown_id),
        (&existing, "create_with_data", shown_id),
        (&new_table, "create", "00ff"),
        (&new_table, "create_with_data", "00ff"),
    ] {
        let case = format!("{mode} into {table}");
        // The role's STS endpoint is a closed port, so a call that sent any request names it.
        let unsigned = UNASSUMABLE.writer_spec(table, mode, export_id);
        let mut made_up = unsigned.clone();
        made_up["signature"] = "00".repeat(32).into();
        for spec in [unsigned, made_up] {
            let error = export_error(
                &mut conn,
                &UNASSUMABLE.call_writer(&spec, SOURCE_TABLE),
                &secrets(),
            );
            for fragment in [
                "the export did not generate this writer spec",
                &format!("Exasol user '{}'", WRITER.0),
                &format!("CONNECTION '{}'", UNASSUMABLE.connection),
            ] {
                assert!(error.contains(fragment), "{case}: {error}");
            }
        }
    }
    assert_unchanged("existing table", &existing, &Some(before));
    assert_unchanged("new table", &new_table, &None);
}

/// Scenario: Every writer asks Lakekeeper before it opens the table
#[test]
fn export_permission_refuses_a_writer_after_the_grant_is_revoked() {
    setup();
    let parent = new_namespace("perm_revoked");
    let child = format!("{parent}.child");
    let table = format!("{child}.t");
    let creates = grant(Scope::Namespace(&parent), "create");
    grant_only(WRITER, &[creates]);
    let delayed =
        format!("(SELECT {SOURCE_SCHEMA}.DELAYED(ID) AS ID FROM {SOURCE_TABLE} WHERE ID = 1)");
    let sql = CHECKED.export(&delayed, &table, "");
    let lacked = format!("lacks the action create_table on namespace {child}");

    let error = std::thread::scope(|scope| {
        let export = scope.spawn(|| export_error(&mut connect_as(WRITER), &sql, &secrets()));
        // The export call creates the child namespace only after its own check passed.
        let deadline = Instant::now() + Duration::from_secs(60);
        while !namespace_exists(WAREHOUSE_AUTHZ, &child) {
            assert!(!export.is_finished(), "the export ended before its writer");
            assert!(Instant::now() < deadline, "{child} must appear");
            std::thread::sleep(Duration::from_millis(100));
        }
        authz_fixture().revoke(&mapped_principal(WRITER), creates);
        export.join().expect("the export must fail")
    });

    assert!(error.contains(&lacked), "{error}");
    assert_unchanged("the writer", &table, &None);
    assert_lacks(
        WRITER,
        &CHECKED.export(&FAILING_SOURCE, &table, ""),
        &format!("create_table on namespace {child}"),
    );
}

/// Scenario: Every writer asks Lakekeeper before it opens the table
#[test]
fn export_permission_refuses_an_appending_writer_after_the_grant_is_revoked() {
    setup();
    let table = format!("{}.t", new_namespace("perm_revoked_append"));
    let before = existing_table(&table);
    let modifies = grant(Scope::Table(&table), "modify");
    grant_only(WRITER, &[modifies]);
    let delayed = format!(
        "(SELECT {SOURCE_SCHEMA}.DELAYED(ID) AS ID, LABEL FROM {SOURCE_TABLE} WHERE ID = 1)"
    );
    let sql = CHECKED.export(&delayed, &table, "");
    let delay = Duration::from_secs(DELAY_SECONDS.into());

    let started = Instant::now();
    let error = std::thread::scope(|scope| {
        let export = scope.spawn(|| export_error(&mut connect_as(WRITER), &sql, &secrets()));
        std::thread::sleep(delay / 2);
        authz_fixture().revoke(&mapped_principal(WRITER), modifies);
        export.join().expect("the export must fail")
    });

    assert!(
        error.contains(&format!("lacks the action commit on table {table}")),
        "{error}"
    );
    // The export call refuses before it reads the delayed source, so a slower refusal is the
    // writer's.
    assert!(
        started.elapsed() >= delay,
        "refused after {:?}",
        started.elapsed()
    );
    assert_unchanged("the writer", &table, &Some(before));
}

/// Scenario: A user that user_mapping cannot map is refused before any request
#[test]
fn export_permission_refuses_an_unmappable_user_before_role_assumption() {
    setup();
    let table = format!("{}.t", run_namespace("perm_unmappable"));
    // SYS falls outside the template's `LK_PERM_` branch, so it maps to an empty principal.
    let mut sys: ExaConn = exa_conn();
    let direct = UNASSUMABLE.call_writer(
        &UNASSUMABLE.writer_spec(&table, "create", "00ff"),
        SOURCE_TABLE,
    );

    for (case, sql) in [
        ("export", UNASSUMABLE.export(&FAILING_SOURCE, &table, "")),
        ("direct call", direct),
    ] {
        assert_refused_before_reading(
            case,
            &mut sys,
            &sql,
            &[
                "refuses the export of Exasol user 'SYS': 'user_mapping' cannot map it",
                "renders an empty principal",
            ],
            &secrets(),
        );
    }
}

/// Scenario: A check that Lakekeeper does not answer refuses the export
#[test]
fn export_permission_refuses_when_the_connection_cannot_inspect_permissions() {
    setup();
    let namespace = new_namespace("perm_inspect");
    let on_namespace = Scope::Namespace(&namespace);
    let table = format!("{namespace}.t");
    let top = run_namespace("perm_inspect_top");
    let describes = grant(Scope::Warehouse, "describe");
    grant_only(WRITER, &[grant(Scope::Warehouse, "create")]);
    let refused = |table: &str| {
        assert_refused_before_reading(
            table,
            &mut connect_as(WRITER),
            &LIMITED.export(&FAILING_SOURCE, table, ""),
            &[
                "/management/v1/action/batch-check answered HTTP 403",
                "CannotInspectPermissions",
                "can_read_assignments on the checked objects, such as manage_grants on the warehouse",
            ],
            &secrets(),
        );
    };

    authz_fixture().set_assignments(&CHECKER, &[describes]);
    refused(&table);
    assert_unchanged("no grant management", &table, &None);

    authz_fixture().set_assignments(
        &CHECKER,
        &[
            describes,
            grant(on_namespace, "manage_grants"),
            grant(on_namespace, "create"),
        ],
    );
    refused(&format!("{top}.t"));
    assert!(!namespace_exists(WAREHOUSE_AUTHZ, &top));
    let sql = LIMITED.export(SOURCE_TABLE, &table, "");
    assert_eq!(exported_rows(&mut connect_as(WRITER), &sql), SOURCE_ROWS);

    authz_fixture().set_assignments(&CHECKER, &[]);
    grant_only(WRITER, &[]);
}
