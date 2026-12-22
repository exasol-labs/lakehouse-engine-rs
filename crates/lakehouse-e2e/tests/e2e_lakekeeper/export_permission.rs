//! Exports through a CONNECTION with `permission_check = 'LAKEKEEPER'`. Each test exports as an
//! Exasol user of its own, into namespaces of its own, under the grants it gives that user.

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::{ExaConn, ExasolUser, authz_fixture, connect_as, grant, recreate_users};
use crate::common::e2e_harness::{
    EXPORT_SCRIPT_NAME, ExportRoute, SCHEMA_NAME, assert_refused_before_reading, exa_conn,
    export_error, exported_rows, failing_source, query_error, run_namespace,
};
use crate::common::lakekeeper::{
    LAKEKEEPER_CATALOG_URI_INTERNAL, STATIC_SECRET_KEY, WAREHOUSE_AUTHZ,
    lakekeeper_connection_password, table_metadata,
};
use crate::common::lakekeeper_authz::{
    CHECKER, OPERATOR, RunObject, Scope, authz_namespace_exists,
};
use crate::common::lakekeeper_generic::ensure_namespace;
use crate::common::stack::{
    CatalogConnectionPassword, build_create_connection_sql, closed_proxy_url_internal,
};
use crate::common::table_state::{EXPORT_ID, snapshot_ids, summary_values};

const SOURCE_SCHEMA: &str = "LK_XPERM_E2E";
const SOURCE_TABLE: &str = "LK_XPERM_E2E.SRC_ROWS";
const SOURCE_ROWS: i64 = 1_000;
/// Returns its first row only after `SLOW_SECONDS`.
const SLOW_SOURCE: &str = "(SELECT LK_XPERM_E2E.SLOW_ID(ID) AS ID FROM LK_XPERM_E2E.SRC_ROWS)";
const SLOW_SECONDS: u32 = 15;
const EMPTY_SOURCE: &str = "(SELECT ID, LABEL FROM LK_XPERM_E2E.SRC_ROWS WHERE ID < 0)";

/// The operator's CONNECTION with the check on.
const CHECKED: &str = "LK_XPERM_CREDS";
/// The same without the check, which SYS exports through to set a table up.
const UNCHECKED: &str = "LK_XPERM_UNCHECKED_CREDS";
/// Logs in as `lakehouse-checker`, which holds only the grants a test gives it.
const NARROW: &str = "LK_XPERM_NARROW_CREDS";
/// Names an AWS IAM role whose STS endpoint is a closed port.
const UNASSUMABLE: &str = "LK_XPERM_UNASSUMABLE_CREDS";

const RIGHT_USER: ExasolUser = ("LK_XPERM_RIGHT", "LkXpermRight2026x");
const DENIED_USER: ExasolUser = ("LK_XPERM_DENIED", "LkXpermDenied2026x");
const VIEW_OWNER: ExasolUser = ("LK_XPERM_VIEWOWNER", "LkXpermViewOwner2026x");
const OWN_TABLE_USER: ExasolUser = ("LK_XPERM_OWNTABLE", "LkXpermOwnTable2026x");
const REVOKED_USER: ExasolUser = ("LK_XPERM_REVOKED", "LkXpermRevoked2026x");
const REVOKED_APPENDER: ExasolUser = ("LK_XPERM_REVOKEDAPPENDER", "LkXpermRevokedAppender2026x");
const FORGER: ExasolUser = ("LK_XPERM_FORGER", "LkXpermForger2026x");
const REPEATER: ExasolUser = ("LK_XPERM_REPEATER", "LkXpermRepeater2026x");
const UNINSPECTED_USER: ExasolUser = ("LK_XPERM_UNINSPECTED", "LkXpermUninspected2026x");
const NARROW_USER: ExasolUser = ("LK_XPERM_NARROWUSER", "LkXpermNarrowUser2026x");
const USERS: [ExasolUser; 10] = [
    RIGHT_USER,
    DENIED_USER,
    VIEW_OWNER,
    OWN_TABLE_USER,
    REVOKED_USER,
    REVOKED_APPENDER,
    FORGER,
    REPEATER,
    UNINSPECTED_USER,
    NARROW_USER,
];

/// Renders an empty id for every user of another prefix, such as SYS.
const TEMPLATE: &str = "{% if user is startingwith('LK_XPERM_') %}\
                        oidc~{{ user | lower }}@lakehouse.test{% endif %}";

fn principal((user, _): ExasolUser) -> String {
    format!("oidc~{}@lakehouse.test", user.to_lowercase())
}

fn setup() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        let fixture = authz_fixture();
        let mut sys = exa_conn();
        recreate_users(&mut sys, &USERS);
        let unchecked = lakekeeper_connection_password(WAREHOUSE_AUTHZ, false);
        let checked = unchecked.clone().with_permission_check(TEMPLATE);
        for (connection, password) in [
            (UNCHECKED, unchecked),
            (CHECKED, checked.clone()),
            (
                NARROW,
                CatalogConnectionPassword {
                    client_id: Some(CHECKER.client_id.to_string()),
                    client_secret: Some(CHECKER.client_secret.to_string()),
                    ..checked.clone()
                },
            ),
            (
                UNASSUMABLE,
                CatalogConnectionPassword {
                    aws_assume_role_arn: Some("arn:aws:iam::000000000000:role/lk-xperm".into()),
                    aws_sts_endpoint: Some(closed_proxy_url_internal()),
                    ..checked
                },
            ),
        ] {
            sys.execute(&build_create_connection_sql(
                connection,
                LAKEKEEPER_CATALOG_URI_INTERNAL,
                &password,
            ));
        }
        sys.execute(&format!("DROP SCHEMA IF EXISTS {SOURCE_SCHEMA} CASCADE"));
        sys.execute(&format!("CREATE SCHEMA {SOURCE_SCHEMA}"));
        sys.execute(&format!(
            "CREATE TABLE {SOURCE_TABLE} AS SELECT CAST(LEVEL AS DECIMAL(9,0)) AS ID, \
             CAST('v' || LEVEL AS VARCHAR(100)) AS LABEL FROM DUAL CONNECT BY LEVEL <= {SOURCE_ROWS}"
        ));
        sys.execute(&format!(
            "CREATE LUA SCALAR SCRIPT {SOURCE_SCHEMA}.SLOW_ID(ID DECIMAL(9,0)) \
             RETURNS DECIMAL(9,0) AS\n\
             local ready = nil\n\
             function run(ctx)\n\
             ready = ready or os.time() + {SLOW_SECONDS}\n\
             while os.time() < ready do end\n\
             return ctx.ID\n\
             end\n/"
        ));
        let script = format!("{SCHEMA_NAME}.{EXPORT_SCRIPT_NAME}");
        for user in USERS {
            let name = user.0;
            for privilege in [
                "EXPORT".to_string(),
                format!("EXECUTE ON SCRIPT {script}"),
                format!("ACCESS ON CONNECTION {CHECKED} FOR SCRIPT {script}"),
                format!("ACCESS ON CONNECTION {NARROW} FOR SCRIPT {script}"),
                format!("SELECT ON SCHEMA {SOURCE_SCHEMA}"),
                format!("EXECUTE ON SCHEMA {SOURCE_SCHEMA}"),
            ] {
                sys.execute(&format!("GRANT {privilege} TO {name}"));
            }
            // Lakekeeper outlives a run, and so do its warehouse grants.
            fixture.set_user_assignments(&principal(user), &[]);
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

/// A new namespace of this run, which the warehouse holds.
fn existing_namespace(purpose: &str) -> String {
    let namespace = run_namespace(purpose);
    ensure_namespace(WAREHOUSE_AUTHZ, &[&namespace]);
    namespace
}

/// Creates `table` with the source's rows, as SYS and the operator, so no test user owns it.
fn create_table(table: &str) {
    assert_eq!(
        exported_rows(&mut exa_conn(), &export(UNCHECKED, SOURCE_TABLE, table, "")),
        SOURCE_ROWS
    );
}

fn metadata(table: &str) -> Option<Value> {
    table_metadata(WAREHOUSE_AUTHZ, table)
}

/// The rows `table` holds by the summary of each of its snapshots, or `None` when it is missing.
fn added_rows(table: &str) -> Option<i64> {
    let metadata = metadata(table)?;
    let added = summary_values(&metadata, "added-records");
    Some(added.iter().map(|rows| rows.parse::<i64>().unwrap()).sum())
}

fn grant_warehouse(user: ExasolUser, relation: &'static str) {
    authz_fixture().set_user_assignments(&principal(user), &[grant(Scope::Warehouse, relation)]);
}

fn grant_on(object: RunObject<'_>, user: ExasolUser, relations: &[&str]) {
    authz_fixture().set_run_grants(object, &principal(user), relations);
}

const SECRETS: [&str; 5] = [
    OPERATOR.client_secret,
    CHECKER.client_secret,
    STATIC_SECRET_KEY,
    "eyJ",
    "Bearer ",
];

/// Asserts that Lakekeeper refuses `user`'s export of `source` for `action` on `object` before any
/// row is read.
#[track_caller]
fn assert_denied(
    user: ExasolUser,
    source: &str,
    table: &str,
    options: &str,
    (action, object): (&str, &str),
) {
    let principal = principal(user);
    assert_refused_before_reading(
        &format!("{action} on {object}"),
        &mut connect_as(user),
        &export(CHECKED, source, table, options),
        &[
            &format!("Exasol user '{}'", user.0),
            &format!("Lakekeeper principal '{principal}'"),
            &format!("may not write into {object}. Lakekeeper denies {action} on it"),
            &format!("Only a Lakekeeper grant that names the principal '{principal}'"),
        ],
        &SECRETS,
    );
}

/// Scenario: An export asks Lakekeeper for the one right its target needs
#[test]
fn export_succeeds_with_exactly_the_right_its_target_needs() {
    setup();
    let mut user = connect_as(RIGHT_USER);
    let mut export_all = |table: &str, options: &str| {
        let rows = exported_rows(&mut user, &export(CHECKED, SOURCE_TABLE, table, options));
        assert_eq!(rows, SOURCE_ROWS, "{table} {options}");
    };

    for (layout, options) in [("parallel", ""), ("single", "SINGLE_COMMIT = 'true'")] {
        for relation in ["modify", "write"] {
            let table = format!(
                "{}.t",
                existing_namespace(&format!("xr_{layout}_{relation}"))
            );
            create_table(&table);
            grant_on(RunObject::Table(&table), RIGHT_USER, &[relation]);
            export_all(&table, options);
            assert_eq!(added_rows(&table), Some(2 * SOURCE_ROWS), "{table}");
        }

        let namespace = existing_namespace(&format!("xr_{layout}_create"));
        grant_on(RunObject::Namespace(&namespace), RIGHT_USER, &["create"]);
        for table in [format!("{namespace}.t"), format!("{namespace}.b.c.t")] {
            export_all(&table, options);
            assert_eq!(added_rows(&table), Some(SOURCE_ROWS), "{table}");
        }

        let table = format!("{}.t", run_namespace(&format!("xr_{layout}_top")));
        grant_warehouse(RIGHT_USER, "create");
        export_all(&table, options);
        authz_fixture().set_user_assignments(&principal(RIGHT_USER), &[]);
        assert_eq!(added_rows(&table), Some(SOURCE_ROWS), "{table}");
    }
}

/// Scenario: A denied export writes nothing and names the missing right
#[test]
fn export_without_the_right_writes_nothing_and_names_it() {
    setup();
    let failing = failing_source(SOURCE_TABLE);
    let namespace = existing_namespace("xd");
    let existing = format!("{namespace}.existing");
    create_table(&existing);
    // Rights on the namespace that none of the exports needs.
    grant_on(
        RunObject::Namespace(&namespace),
        DENIED_USER,
        &["select", "describe"],
    );
    let top = run_namespace("xd_top");
    let on_namespace = format!("namespace '{namespace}'");
    let cases = [
        (existing.clone(), ("commit", format!("table '{existing}'"))),
        (
            format!("{namespace}.missing"),
            ("create_table", on_namespace.clone()),
        ),
        (
            format!("{namespace}.b.c.t"),
            ("create_namespace", on_namespace),
        ),
        (
            format!("{top}.t"),
            ("create_namespace", format!("warehouse '{WAREHOUSE_AUTHZ}'")),
        ),
    ];
    let snapshots = || snapshot_ids(&metadata(&existing).expect("the seeded table"));
    let before = snapshots();
    let assert_nothing_written = || {
        assert_eq!(snapshots(), before, "{existing} gains no snapshot");
        for (table, _) in &cases[1..] {
            assert!(metadata(table).is_none(), "{table} must not exist");
        }
        for missing in [format!("{namespace}.b"), top.clone()] {
            assert!(
                !authz_namespace_exists(authz_fixture(), &missing),
                "{missing} must not exist"
            );
        }
    };

    for (table, (action, object)) in &cases {
        for (source, options) in [
            (failing.as_str(), ""),
            (failing.as_str(), "SINGLE_COMMIT = 'true'"),
            (EMPTY_SOURCE, ""),
        ] {
            assert_denied(DENIED_USER, source, table, options, (action, object));
        }
    }
    assert_nothing_written();

    let (_, (action, object)) = &cases[0];
    grant_on(RunObject::Table(&existing), DENIED_USER, &["modify"]);
    let append = export(CHECKED, EMPTY_SOURCE, &existing, "");
    assert_eq!(exported_rows(&mut connect_as(DENIED_USER), &append), 0);
    grant_on(RunObject::Table(&existing), DENIED_USER, &[]);
    assert_denied(DENIED_USER, &failing, &existing, "", (action, object));
    assert_nothing_written();
}

/// Scenario: An export asks Lakekeeper for the one right its target needs
/// Scenario: A denied export writes nothing and names the missing right
#[test]
fn export_from_a_view_checks_the_user_who_exports_not_the_views_owner() {
    setup();
    let namespace = existing_namespace("xv");
    let view = "LK_XPERM_VIEWS.ROWS_V";
    let mut sys = exa_conn();
    sys.execute("DROP SCHEMA IF EXISTS LK_XPERM_VIEWS CASCADE");
    sys.execute("CREATE SCHEMA LK_XPERM_VIEWS");
    sys.execute(&format!(
        "CREATE VIEW {view} AS SELECT * FROM {SOURCE_TABLE}"
    ));
    sys.execute(&format!(
        "ALTER SCHEMA LK_XPERM_VIEWS CHANGE OWNER {}",
        VIEW_OWNER.0
    ));
    for user in [RIGHT_USER, DENIED_USER] {
        sys.execute(&format!("GRANT SELECT ON {view} TO {}", user.0));
    }
    let on_namespace = format!("namespace '{namespace}'");
    let denied = ("create_table", on_namespace.as_str());

    grant_on(RunObject::Namespace(&namespace), VIEW_OWNER, &["create"]);
    let table = format!("{namespace}.t");
    assert_denied(DENIED_USER, view, &table, "", denied);

    grant_on(RunObject::Namespace(&namespace), VIEW_OWNER, &[]);
    grant_on(RunObject::Namespace(&namespace), RIGHT_USER, &["create"]);
    assert_eq!(
        exported_rows(
            &mut connect_as(RIGHT_USER),
            &export(CHECKED, view, &table, "")
        ),
        SOURCE_ROWS
    );
    let by_owner = format!("{namespace}.by_owner");
    assert_denied(VIEW_OWNER, view, &by_owner, "", denied);
}

/// Scenario: A table that an export creates gives the exporting user no right on it
#[test]
fn export_into_its_own_new_table_needs_a_commit_grant() {
    setup();
    let namespace = existing_namespace("xo");
    let table = format!("{namespace}.t");
    grant_on(
        RunObject::Namespace(&namespace),
        OWN_TABLE_USER,
        &["create"],
    );
    let sql = export(CHECKED, SOURCE_TABLE, &table, "");
    let mut user = connect_as(OWN_TABLE_USER);

    assert_eq!(exported_rows(&mut user, &sql), SOURCE_ROWS);
    assert_denied(
        OWN_TABLE_USER,
        &failing_source(SOURCE_TABLE),
        &table,
        "",
        ("commit", &format!("table '{table}'")),
    );
    grant_on(RunObject::Table(&table), OWN_TABLE_USER, &["modify"]);
    assert_eq!(exported_rows(&mut user, &sql), SOURCE_ROWS);

    assert_eq!(added_rows(&table), Some(2 * SOURCE_ROWS));
}

/// Scenario: A right revoked after the statement started refuses the writers
#[test]
fn export_writers_refuse_a_right_revoked_after_the_start() {
    setup();
    for (layout, options) in [("parallel", ""), ("single", "SINGLE_COMMIT = 'true'")] {
        let namespace = run_namespace(&format!("xw_{layout}"));
        let table = format!("{namespace}.t");
        grant_warehouse(REVOKED_USER, "create");
        let sql = export(CHECKED, SLOW_SOURCE, &table, options);
        let running = std::thread::spawn(move || {
            let error = export_error(&mut connect_as(REVOKED_USER), &sql, &SECRETS);
            (error, Instant::now())
        });

        let deadline = Instant::now() + Duration::from_secs(60);
        while !authz_namespace_exists(authz_fixture(), &namespace) {
            assert!(
                !running.is_finished() && Instant::now() < deadline,
                "{layout}: the export must create {namespace} before its source returns a row"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
        authz_fixture().set_user_assignments(&principal(REVOKED_USER), &[]);
        let revoked = Instant::now();
        let (error, ended) = running.join().expect("the export thread");

        assert!(
            ended > revoked,
            "{layout}: the right was revoked while the export ran"
        );
        for fragment in [
            principal(REVOKED_USER),
            format!("may not write into namespace '{namespace}'"),
            "denies create_table".to_string(),
        ] {
            assert!(error.contains(&fragment), "{layout}: {fragment}: {error}");
        }
        assert!(metadata(&table).is_none(), "{table} must not exist");
    }
}

/// Scenario: A right revoked after the statement started refuses the writers
#[test]
fn export_appending_writer_refuses_a_grant_revoked_after_the_start() {
    setup();
    let table = format!("{}.t", existing_namespace("xwa"));
    create_table(&table);
    let before = snapshot_ids(&metadata(&table).unwrap());
    grant_on(RunObject::Table(&table), REVOKED_APPENDER, &["modify"]);
    let sql = export(CHECKED, SLOW_SOURCE, &table, "");
    // The slow source counts whole seconds, so it can answer up to one second early.
    let delay = Duration::from_secs((SLOW_SECONDS - 1).into());

    let started = Instant::now();
    let running =
        std::thread::spawn(move || export_error(&mut connect_as(REVOKED_APPENDER), &sql, &SECRETS));
    std::thread::sleep(delay / 2);
    grant_on(RunObject::Table(&table), REVOKED_APPENDER, &[]);
    let error = running.join().expect("the export thread");

    // The first call refuses before it reads the slow source, so a later refusal is a writer's.
    assert!(started.elapsed() >= delay, "after {:?}", started.elapsed());
    for fragment in [
        principal(REVOKED_APPENDER),
        format!("may not write into table '{table}'. Lakekeeper denies commit on it"),
    ] {
        assert!(error.contains(&fragment), "{fragment}: {error}");
    }
    assert_eq!(snapshot_ids(&metadata(&table).unwrap()), before);
}

/// The `lakehouse.export-id` of the export that created `table`.
fn export_id(table: &str) -> String {
    metadata(table).expect("an exported table")["properties"][EXPORT_ID]
        .as_str()
        .expect("a table that an export created carries its ID")
        .to_string()
}

/// A direct writer call over the source's rows, with the writer spec that an export of them would
/// generate for `mode` and `export_id`.
fn direct_call(connection: &str, table: &str, mode: &str, export_id: &str) -> String {
    let spec = json!({
        "connection": connection,
        "table": table,
        "export_id": export_id,
        "columns": ["ID", "LABEL"],
        "mode": mode,
        "allow_http": true,
        "partition_by": [],
    });
    format!("SELECT {SCHEMA_NAME}.{EXPORT_SCRIPT_NAME}('{spec}', ID, LABEL) FROM {SOURCE_TABLE}")
}

/// Asserts that Exasol user `conn` cannot create, or add rows to, `table` as a creating writer.
#[track_caller]
fn assert_bound_to_its_statement(conn: &mut ExaConn, table: &str, export_id: &str) {
    for mode in ["create", "create_with_data"] {
        let error = query_error(conn, &direct_call(CHECKED, table, mode, export_id));
        for fragment in [
            format!("CONNECTION '{CHECKED}' sets permission_check"),
            "this writer spec belongs to another statement".to_string(),
        ] {
            assert!(error.contains(&fragment), "{mode} {export_id}: {error}");
        }
    }
}

/// Scenario: A direct call of the writer cannot skip the check
#[test]
fn export_writer_refuses_a_forged_spec() {
    setup();
    let namespace = existing_namespace("xf");
    let table = format!("{namespace}.t");
    create_table(&table);
    grant_on(RunObject::Namespace(&namespace), FORGER, &["create"]);
    let before = snapshot_ids(&metadata(&table).unwrap());
    let created_by = export_id(&table);
    let mut forger = connect_as(FORGER);

    for forged in [created_by.as_str(), "made-up"] {
        assert_bound_to_its_statement(&mut forger, &table, forged);
    }
    let missing = format!("{namespace}.missing");
    assert_bound_to_its_statement(&mut forger, &missing, "made-up");
    let append = query_error(
        &mut forger,
        &direct_call(CHECKED, &table, "append", &created_by),
    );
    assert!(
        append.contains("Lakekeeper denies commit on it")
            && append.contains(&format!("may not write into table '{table}'")),
        "{append}"
    );
    assert_eq!(snapshot_ids(&metadata(&table).unwrap()), before);
    assert!(metadata(&missing).is_none(), "{missing} must not exist");

    // Without the check the same spec appends, so only the binding stopped it above.
    exa_conn().execute(&direct_call(UNCHECKED, &table, "create", &created_by));
    assert_eq!(added_rows(&table), Some(2 * SOURCE_ROWS));
}

/// Scenario: A creating writer accepts only the writer spec of its own statement
#[test]
fn export_writer_refuses_the_spec_of_the_users_earlier_export() {
    setup();
    let namespace = existing_namespace("xp");
    let table = format!("{namespace}.t");
    grant_on(RunObject::Namespace(&namespace), REPEATER, &["create"]);
    let mut user = connect_as(REPEATER);
    let sql = export(CHECKED, SOURCE_TABLE, &table, "");
    assert_eq!(exported_rows(&mut user, &sql), SOURCE_ROWS);
    let before = snapshot_ids(&metadata(&table).unwrap());

    // The same session, so only the statement differs.
    assert_bound_to_its_statement(&mut user, &table, &export_id(&table));

    assert_eq!(snapshot_ids(&metadata(&table).unwrap()), before);
}

/// Leaves the CONNECTION identity of `NARROW` exactly `relations` on `namespace`.
fn narrow_connection_to(namespace: &str, relations: &[&str]) {
    let fixture = authz_fixture();
    fixture.set_assignments(&CHECKER, &[]);
    fixture.set_run_grants(
        RunObject::Namespace(namespace),
        fixture.principal_id(&CHECKER),
        relations,
    );
}

/// Scenario: A failed check refuses the export and names the cause
#[test]
fn export_refuses_when_the_connection_cannot_inspect_the_target() {
    setup();
    narrow_connection_to(&existing_namespace("xi"), &["manage_grants", "create"]);
    let top = run_namespace("xi_top");

    assert_refused_before_reading(
        "a missing top level",
        &mut connect_as(UNINSPECTED_USER),
        &export(
            NARROW,
            &failing_source(SOURCE_TABLE),
            &format!("{top}.t"),
            "",
        ),
        &[
            "/management/v1/action/batch-check",
            "HTTP 403",
            "CannotInspectPermissions",
            &format!(
                "can_read_assignments on warehouse '{WAREHOUSE_AUTHZ}', such as manage_grants"
            ),
        ],
        &SECRETS,
    );

    assert!(!authz_namespace_exists(authz_fixture(), &top));
}

/// Scenario: manage_grants on a namespace is enough for exports into it
#[test]
fn export_needs_grant_inspection_only_on_the_target_namespace() {
    setup();
    let namespace = existing_namespace("xn");
    let table = format!("{namespace}.t");
    narrow_connection_to(&namespace, &["manage_grants", "create"]);
    grant_on(
        RunObject::Namespace(&namespace),
        NARROW_USER,
        &["create", "modify"],
    );
    let mut user = connect_as(NARROW_USER);

    for _ in 0..2 {
        assert_eq!(
            exported_rows(&mut user, &export(NARROW, SOURCE_TABLE, &table, "")),
            SOURCE_ROWS
        );
    }

    assert_eq!(added_rows(&table), Some(2 * SOURCE_ROWS));
}

/// Scenario: An exporting user that user_mapping cannot map is refused before any request
#[test]
fn export_refuses_an_unmappable_user_before_role_assumption() {
    setup();

    assert_refused_before_reading(
        "SYS maps to an empty id",
        &mut exa_conn(),
        &export(
            UNASSUMABLE,
            &failing_source(SOURCE_TABLE),
            &format!("{}.t", run_namespace("xu")),
            "",
        ),
        &[
            "refuses the export of Exasol user 'SYS': 'user_mapping' cannot map it",
            "renders an empty principal",
        ],
        &SECRETS,
    );
}
