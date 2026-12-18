//! The OPA permission check against the stack's OPA, whose policy wraps the Lakekeeper bridge, and
//! the OPA fixture tables through a virtual schema that checks nothing.

use std::sync::OnceLock;

use serde_json::Value;

use super::generic_tables::{delta_generic, grant_on_vended_warehouse};
use super::{
    ExasolUser, assert_no_secret_or_token, connect_as, create_proxy_virtual_schema,
    proxy_catalog_uri, recreate_users, select_table, setup, sorted_rows, token_post,
};
use crate::common::e2e_harness::{
    VsProps, create_virtual_schema_with_password, error_text, exa_conn, explain_virtual_sql,
};
use crate::common::lakekeeper::{
    LAKEKEEPER_CATALOG_URI_INTERNAL, WAREHOUSE_AUTHZ, WAREHOUSE_VENDED,
    lakekeeper_connection_password,
};
use crate::common::lakekeeper_authz::{
    BRIDGE, CHECK_ID, Grant, READER_B, batch_check, ensure_authz_fixture,
};
use crate::common::lakekeeper_generic::ensure_namespace;
use crate::common::opa_fixture::{
    CONN_OPA, OPA_ALLOWED, OPA_BRIDGE_POLICY_URI_INTERNAL, OPA_COLUMNS, OPA_DENIED,
    OPA_DENIED_COLUMN, OPA_DENIED_MIXED, OPA_NAMESPACE, OPA_POLICY_URI_INTERNAL, VS_OPA,
    ensure_opa_virtual_schema, opa_rows,
};
use crate::common::seed::{E2E_NAMESPACE, E2E_TABLE, SEED_TOTAL_ROWS};
use crate::common::stack::{
    self, CatalogConnectionPassword, assert_resolves_only_through_proxy,
    build_create_connection_sql, url_host, via_proxy,
};

const VS_CHECKED: &str = "LK_OPA_CHECKED";
const CONN_CHECKED: &str = "LK_OPA_CHECKED_CREDS";
/// Each test swaps its own payload into this CONNECTION.
const VS_SWAPPED: &str = "LK_OPA_SWAPPED";
const CONN_SWAPPED: &str = "LK_OPA_SWAPPED_CREDS";
const VS_OPA_PROXY: &str = "LK_OPA_PROXY";
const VIEW_SCHEMA: &str = "LK_OPA_VIEWS";

/// Reads `allowed`, and holds grants on the two tables whose secret column the policy denies.
const READER: ExasolUser = ("LK_OPA_READER", "LkOpaReader2026x");
/// Holds grants on `allowed` and `denied`, which the policy alone does not deny.
const WIDE_READER: ExasolUser = ("LK_OPA_WIDE_READER", "LkOpaWideReader2026x");
/// [`WIDE_READER`]'s grants, under the one Trino user that the policy denies the catalog.
const CATALOG_DENIED: ExasolUser = ("LK_OPA_CATALOG_DENIED", "LkOpaCatalogDenied2026x");
/// One test revokes this user's grant.
const REVOKED: ExasolUser = ("LK_OPA_REVOKED", "LkOpaRevoked2026x");
/// Holds no grant and reaches the virtual schema only through `READER`'s view.
const VIEW_READER: ExasolUser = ("LK_OPA_VIEW_READER", "LkOpaViewReader2026x");
const USERS: [ExasolUser; 5] = [READER, WIDE_READER, CATALOG_DENIED, REVOKED, VIEW_READER];

/// The output carries no `oidc~`, because the bridge adds it.
const TEMPLATE: &str = "{% if user is startingwith(\"LK_OPA_\") %}\
     lk.{{ user[3:]|lower }}@lakehouse.test{% endif %}";

fn trino_user((user, _): ExasolUser) -> String {
    format!("lk.{}@lakehouse.test", user["LK_".len()..].to_lowercase())
}

fn opa_table(table: &str) -> String {
    format!("{OPA_NAMESPACE}.{table}")
}

fn virtual_table(vs: &str, table: &str) -> String {
    format!("{vs}.{}", table.to_uppercase())
}

/// The CONNECTION logs in as a reader that manages no grant, which the Lakekeeper check needs.
fn checked_password(policy_uri: &str) -> CatalogConnectionPassword {
    CatalogConnectionPassword {
        client_id: Some(READER_B.client_id.to_string()),
        client_secret: Some(READER_B.client_secret.to_string()),
        ..lakekeeper_connection_password(WAREHOUSE_AUTHZ, false)
    }
    .with_opa_check(TEMPLATE, policy_uri)
}

fn grant_only(user: ExasolUser, grants: &[Grant]) {
    let principal = format!("oidc~{}", trino_user(user));
    ensure_authz_fixture().set_user_assignments(&principal, grants);
}

fn opa_setup() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        setup();
        ensure_authz_fixture();
        ensure_opa_virtual_schema();
        let mut sys = exa_conn();
        sys.execute(&format!("DROP SCHEMA IF EXISTS {VIEW_SCHEMA} CASCADE"));
        recreate_users(&mut sys, &USERS);
        sys.execute(&format!("GRANT CREATE SCHEMA, CREATE VIEW TO {}", READER.0));
        for (vs, conn) in [(VS_CHECKED, CONN_CHECKED), (VS_SWAPPED, CONN_SWAPPED)] {
            create_virtual_schema_with_password(
                &mut sys,
                &VsProps::new(vs, OPA_NAMESPACE).with_catalog_conn_name(conn),
                LAKEKEEPER_CATALOG_URI_INTERNAL,
                &checked_password(OPA_POLICY_URI_INTERNAL),
            );
            for (user, _) in USERS.into_iter().filter(|user| *user != VIEW_READER) {
                sys.execute(&format!("GRANT SELECT ON SCHEMA {vs} TO {user}"));
            }
        }

        let wide = [select_table(OPA_ALLOWED), select_table(OPA_DENIED)];
        grant_only(
            READER,
            &[
                select_table(OPA_ALLOWED),
                select_table(OPA_DENIED_COLUMN),
                select_table(OPA_DENIED_MIXED),
            ],
        );
        grant_only(WIDE_READER, &wide);
        grant_only(CATALOG_DENIED, &wide);
        grant_only(VIEW_READER, &[]);
    });
}

fn swap_connection(password: &CatalogConnectionPassword) {
    exa_conn().execute(&build_create_connection_sql(
        CONN_SWAPPED,
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        password,
    ));
}

/// Runs `sql` as `user`, which the check must refuse for each table in `denied`, with the
/// columns its request asked about, and no other.
fn assert_refused(user: ExasolUser, sql: &str, denied: &[(&str, &[&str])]) -> String {
    let tables: Vec<String> = denied
        .iter()
        .map(|(table, columns)| denial(&opa_table(table), columns))
        .collect();
    assert_refused_for(user, sql, &tables.join(", "))
}

/// How the error names `table` and the columns its request asked about.
fn denial(table: &str, columns: &[&str]) -> String {
    if columns.is_empty() {
        format!("{table} (no column)")
    } else {
        format!("{table} (columns {})", columns.join(", "))
    }
}

/// [`assert_refused`] for tables outside the OPA namespace, as the message lists them.
fn assert_refused_for(user: ExasolUser, sql: &str, denied: &str) -> String {
    let message = error_text(
        &connect_as(user).try_execute(sql),
        &format!("{}: {sql}", user.0),
    );
    for part in [
        "the OPA permission check refuses the query",
        &format!("Exasol user '{}'", user.0),
        &format!("the Trino user '{}'", trino_user(user)),
        &format!("may not read {denied}. "),
    ] {
        assert!(message.contains(part), "{sql}: needs {part:?}: {message}");
    }
    assert_no_secret_or_token(&message);
    message
}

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

fn select(columns: &[&str], vs: &str, table: &str) -> String {
    format!(
        "SELECT {} FROM {} ORDER BY id",
        columns.join(", "),
        virtual_table(vs, table)
    )
}

/// Scenario: OPA fields without OPA_TRINO have no effect
#[test]
fn opa_fixture_tables_read_in_full_without_a_permission_check() {
    opa_setup();
    let mut conn = exa_conn();

    for table in [OPA_ALLOWED, OPA_DENIED, OPA_DENIED_COLUMN, OPA_DENIED_MIXED] {
        let sql = select(&OPA_COLUMNS, VS_OPA, table);
        assert_eq!(conn.query_columns(&sql), seeded(&OPA_COLUMNS), "{sql}");
    }
}

/// Scenario: The OPA policy decides a live Exasol user's query
/// Scenario: A denial by OPA refuses the whole query
#[test]
fn the_opa_policy_decides_each_fixture_tables_query() {
    opa_setup();
    let fixture = ensure_authz_fixture();
    let inspects = batch_check(
        &READER_B.token(),
        &[fixture.read_check_at(
            CHECK_ID,
            &format!("oidc~{}", trino_user(REVOKED)),
            OPA_NAMESPACE,
            OPA_ALLOWED,
        )],
    );
    assert_eq!(
        inspects.error_type(),
        Some("CannotInspectPermissions"),
        "the CONNECTION's identity must hold no grant that includes can_read_assignments"
    );
    grant_only(
        REVOKED,
        &[select_table(OPA_ALLOWED), select_table(OPA_DENIED_COLUMN)],
    );
    let allowed = select(&OPA_COLUMNS, VS_CHECKED, OPA_ALLOWED);

    assert_eq!(
        connect_as(REVOKED).query_columns(&allowed),
        seeded(&OPA_COLUMNS)
    );
    assert_eq!(
        connect_as(REVOKED).query_columns(&select(&["id", "name"], VS_CHECKED, OPA_DENIED_COLUMN)),
        seeded(&["id", "name"])
    );
    for (columns, table) in [
        (&OPA_COLUMNS[..], OPA_DENIED),
        (&["id", "secret"], OPA_DENIED_COLUMN),
    ] {
        assert_refused(
            REVOKED,
            &select(columns, VS_CHECKED, table),
            &[(table, columns)],
        );
    }

    grant_only(REVOKED, &[select_table(OPA_DENIED_COLUMN)]);

    assert_refused(REVOKED, &allowed, &[(OPA_ALLOWED, &OPA_COLUMNS)]);
}

/// Scenario: The adapter sends Trino's authorization input for reading a table
#[test]
fn opa_check_applies_a_lower_case_rule_to_a_mixed_case_table() {
    opa_setup();

    // The reader holds a grant on the table, so only the policy's lower-case rule refuses it.
    // OPA receives the column `Secret` as `secret`, and the error names it so.
    assert_refused(
        READER,
        &select(&["id", "secret"], VS_CHECKED, OPA_DENIED_MIXED),
        &[(OPA_DENIED_MIXED, &["id", "secret"])],
    );
}

/// Scenario: The adapter sends Trino's authorization input for reading a table
#[test]
fn opa_check_sends_the_configured_trino_catalog_name() {
    opa_setup();
    swap_connection(
        &checked_password(OPA_POLICY_URI_INTERNAL).with_field("opa_trino_catalog", "Lake_Prod"),
    );

    // The reader may read the table, so only a catalog name that the bridge does not manage
    // refuses it.
    let message = assert_refused(
        READER,
        &select(&["id"], VS_SWAPPED, OPA_ALLOWED),
        &[(OPA_ALLOWED, &["id"])],
    );

    assert!(
        message.contains("denies AccessCatalog")
            && message.contains("the Trino catalog 'Lake_Prod'"),
        "{message}"
    );
}

/// Scenario: A denial by OPA refuses the whole query
#[test]
fn opa_check_refuses_a_join_with_a_denied_table_and_a_denied_catalog() {
    opa_setup();
    let join = |left: &str, right: &str| {
        format!(
            "SELECT a.id, b.name FROM {} a JOIN {} b ON a.id = b.id",
            virtual_table(VS_CHECKED, left),
            virtual_table(VS_CHECKED, right)
        )
    };

    // `a` reads `id`, `b` reads `id` and `name`.
    let (a, b): (&[&str], &[&str]) = (&["id"], &["id", "name"]);
    for (left, right, denied) in [(OPA_ALLOWED, OPA_DENIED, b), (OPA_DENIED, OPA_ALLOWED, a)] {
        let message = assert_refused(READER, &join(left, right), &[(OPA_DENIED, denied)]);
        assert!(!message.contains(&opa_table(OPA_ALLOWED)), "{message}");
        assert!(message.contains("denies SelectFromColumns"), "{message}");

        let message = assert_refused(CATALOG_DENIED, &join(left, right), &[(left, a), (right, b)]);
        assert!(
            message.contains("denies AccessCatalog")
                && message.contains("the Trino catalog 'lakehouse_authz'"),
            "{message}"
        );
    }
}

/// Scenario: OPA decides every table before the statement first reads it
/// Scenario: OPA decides the columns that a query reads
#[test]
fn opa_check_decides_every_query_shape() {
    opa_setup();
    // Each shape with the columns it reads from `denied`.
    let shapes: [(&str, &[&str]); 9] = [
        (
            "SELECT id, name FROM {denied} WHERE id > 1",
            &["id", "name"],
        ),
        ("SELECT COUNT(*), SUM(amount) FROM {denied}", &["amount"]),
        ("SELECT COUNT(*) FROM {denied}", &[]),
        (
            "SELECT name, COUNT(*) FROM {denied} GROUP BY name",
            &["name"],
        ),
        ("SELECT COUNT(DISTINCT name) FROM {denied}", &["name"]),
        (
            "SELECT id, name FROM {denied} ORDER BY name DESC, id LIMIT 2",
            &["id", "name"],
        ),
        (
            "SELECT COUNT(DISTINCT name), COUNT(DISTINCT secret) FROM {denied}",
            &["name", "secret"],
        ),
        (
            "SELECT a.id, b.name FROM {allowed} a JOIN {denied} b ON a.id = b.id",
            &["id", "name"],
        ),
        (
            "SELECT a.id, b.name FROM {denied} a JOIN {denied} b ON a.id = b.id",
            &["id", "name"],
        ),
    ];

    for (shape, read) in shapes {
        let over = |vs: &str| {
            shape
                .replace("{allowed}", &virtual_table(vs, OPA_ALLOWED))
                .replace("{denied}", &virtual_table(vs, OPA_DENIED))
        };
        let (checked, unchecked) = (over(VS_CHECKED), over(VS_OPA));
        let mut reader = connect_as(WIDE_READER);

        assert_eq!(
            explain_virtual_sql(&mut reader, &checked)
                .replace(CONN_CHECKED, CONN_OPA)
                .replace(VS_CHECKED, VS_OPA),
            explain_virtual_sql(&mut exa_conn(), &unchecked),
            "{shape}: the check leaves the pushdown SQL unchanged"
        );
        let expected = sorted_rows(&mut exa_conn(), &unchecked);
        assert!(!expected.is_empty(), "{shape}");
        assert_eq!(sorted_rows(&mut reader, &checked), expected, "{shape}");
        assert_refused(READER, &checked, &[(OPA_DENIED, read)]);
    }
}

/// Scenario: OPA decides the columns that a query reads
#[test]
fn opa_check_decides_the_columns_a_query_reads() {
    opa_setup();
    for table in [OPA_DENIED_COLUMN, OPA_DENIED_MIXED] {
        let over = |vs: &str, shape: &str| {
            shape
                .replace("{allowed}", &virtual_table(vs, OPA_ALLOWED))
                .replace("{t}", &virtual_table(vs, table))
        };
        let mut reader = connect_as(READER);
        for shape in [
            "SELECT id, name, amount FROM {t}",
            "SELECT COUNT(*) FROM {t}",
            "SELECT 1 FROM {t}",
        ] {
            let checked = over(VS_CHECKED, shape);
            let expected = sorted_rows(&mut exa_conn(), &over(VS_OPA, shape));
            assert!(!expected.is_empty(), "{checked}");
            assert_eq!(sorted_rows(&mut reader, &checked), expected, "{checked}");
        }
        assert_eq!(
            reader.query_columns(&over(VS_CHECKED, "SELECT COUNT(*) FROM {t}")),
            [[Value::from(4)]],
            "{table}"
        );

        // Each refused shape with the columns it reads, and a part of the unchecked schema's
        // pushdown SQL that shows its clause is pushed, not only its select list.
        let refused: [(&str, &[&str], Option<&str>); 10] = [
            ("SELECT secret FROM {t}", &["secret"], None),
            (
                "SELECT id FROM {t} WHERE secret IS NULL",
                &["id", "secret"],
                Some("IS NULL"),
            ),
            (
                "SELECT secret, COUNT(*) FROM {t} GROUP BY secret",
                &["secret"],
                Some("GROUP BY"),
            ),
            (
                "SELECT id FROM {t} ORDER BY secret LIMIT 2",
                &["id", "secret"],
                Some("ORDER BY"),
            ),
            ("SELECT MAX(secret) FROM {t}", &["secret"], Some("MAX(")),
            (
                "SELECT a.id FROM {allowed} a JOIN {t} b ON a.name = b.secret",
                &["secret"],
                Some("JOIN"),
            ),
            ("SELECT * FROM {t}", &OPA_COLUMNS, None),
            (
                "SELECT name FROM {t} GROUP BY name HAVING MAX(secret) IS NULL",
                &["name", "secret"],
                Some("HAVING"),
            ),
            (
                "SELECT a.id, b.secret FROM {t} a JOIN {t} b ON a.id = b.id",
                &["id", "secret"],
                None,
            ),
            (
                "SELECT secret, id, secret FROM {t}",
                &["id", "secret"],
                None,
            ),
        ];
        for (shape, read, pushed) in refused {
            if let Some(pushed) = pushed {
                let pushdown = explain_virtual_sql(&mut exa_conn(), &over(VS_OPA, shape));
                assert!(
                    pushdown.contains(pushed),
                    "{shape}: the pushdown carries {pushed:?}: {pushdown}"
                );
            }
            assert_refused(READER, &over(VS_CHECKED, shape), &[(table, read)]);
        }
    }
}

/// Scenario: A later pushdown reuses a decision only for the same column set
#[test]
fn a_later_pushdown_asks_opa_about_its_whole_column_set() {
    opa_setup();
    let t = virtual_table(VS_CHECKED, OPA_DENIED_COLUMN);
    // Each branch filters its own rows, so every branch is a pushdown of its own.
    let allowed = format!("SELECT name FROM {t} WHERE id <= 1");
    let denied = format!("SELECT secret FROM {t} WHERE id > 2");

    for branches in [[&allowed, &denied], [&denied, &allowed]] {
        let sql = format!("{} UNION ALL {}", branches[0], branches[1]);
        assert_refused(READER, &sql, &[(OPA_DENIED_COLUMN, &["id", "secret"])]);
    }
}

/// Scenario: An OPA request without a boolean decision refuses the query
#[test]
fn opa_check_refuses_without_a_boolean_decision() {
    opa_setup();
    let package = OPA_POLICY_URI_INTERNAL
        .strip_suffix("/allow")
        .expect("the decision is the package's rule `allow`");
    let undefined = format!("{package}/nope");
    let closed = format!("{}/v1/data/allow", stack::closed_proxy_url_internal());
    let sql = select(&["id"], VS_SWAPPED, OPA_ALLOWED);

    for (policy_uri, parts) in [
        (
            undefined.as_str(),
            &["HTTP 200", "names no decision", "{}"][..],
        ),
        (
            package,
            &["HTTP 200", "not a JSON boolean", "\"allow\":true"],
        ),
        (&closed, &["could not be completed"]),
    ] {
        swap_connection(&checked_password(policy_uri));

        let message = error_text(&connect_as(READER).try_execute(&sql), policy_uri);

        let named = format!("opa_policy_uri '{policy_uri}'");
        for part in parts.iter().copied().chain([named.as_str()]) {
            assert!(message.contains(part), "needs {part:?}: {message}");
        }
        assert_no_secret_or_token(&message);
    }
}

/// Scenario: A user that user_mapping cannot map to a Trino user is refused before any request
#[test]
fn opa_check_refuses_an_unmappable_user_before_any_request() {
    opa_setup();
    // The role's STS endpoint is a closed port, so any earlier request shows an STS error.
    swap_connection(&CatalogConnectionPassword {
        aws_assume_role_arn: Some("arn:aws:iam::000000000000:role/lk-opa".to_string()),
        aws_sts_endpoint: Some(stack::closed_proxy_url_internal()),
        ..checked_password(&format!("{}/allow", stack::closed_proxy_url_internal()))
    });

    // SYS falls outside the template's `LK_OPA_` branch, so it maps to an empty name.
    let sql = select(&["id"], VS_SWAPPED, OPA_ALLOWED);
    let message = error_text(&exa_conn().try_execute(&sql), &sql);

    assert!(
        message.contains("Exasol user 'SYS': 'user_mapping' cannot map it to a Trino user"),
        "{message}"
    );
}

/// Scenario: The OPA policy decides a live Exasol user's query
#[test]
fn opa_check_sees_the_user_who_queries_a_view_not_its_owner() {
    opa_setup();
    let view = format!("{VIEW_SCHEMA}.ALLOWED_V");
    let mut owner = connect_as(READER);
    owner.execute(&format!("CREATE SCHEMA {VIEW_SCHEMA}"));
    owner.execute(&format!(
        "CREATE VIEW {view} AS SELECT id FROM {}",
        virtual_table(VS_CHECKED, OPA_ALLOWED)
    ));
    owner.execute(&format!("GRANT SELECT ON {view} TO {}", VIEW_READER.0));
    let query = format!("SELECT id FROM {view} ORDER BY id");

    assert_eq!(owner.query_columns(&query), seeded(&["id"]));
    assert_refused(VIEW_READER, &query, &[(OPA_ALLOWED, &["id"])]);
}

/// Scenario: OPA decides every table before the statement first reads it
/// Scenario: A later pushdown reuses a decision only for the same column set
#[test]
fn an_opa_checked_statement_asks_once_per_new_table() {
    opa_setup();
    create_proxy_virtual_schema();
    let policy_uri = via_proxy(OPA_POLICY_URI_INTERNAL);
    assert_resolves_only_through_proxy(url_host(&policy_uri));
    let mut sys = exa_conn();
    create_virtual_schema_with_password(
        &mut sys,
        &VsProps::new(VS_OPA_PROXY, OPA_NAMESPACE).proxied("LK_OPA_PROXY_CREDS"),
        &proxy_catalog_uri(),
        &checked_password(&policy_uri).via_proxy(),
    );
    sys.execute(&format!(
        "GRANT SELECT ON SCHEMA {VS_OPA_PROXY} TO {}",
        WIDE_READER.0
    ));
    let allowed = virtual_table(VS_OPA_PROXY, OPA_ALLOWED);
    let further = format!("SELECT 1 FROM {}", virtual_table(VS_OPA_PROXY, OPA_DENIED));
    // Each branch filters its own rows, so every branch is a pushdown of its own.
    let first = format!("SELECT 1 FROM {allowed} WHERE ID <= 1");
    let again = format!("SELECT 1 FROM {allowed} WHERE ID > 2");
    // Reads `[id]`, and `[id, name]` with the one row that `first` does not return.
    let by_id = format!("SELECT ID FROM {allowed} WHERE ID <= 1");
    let by_name = format!("SELECT ID FROM {allowed} WHERE ID > 3 AND NAME IS NOT NULL");

    for (branches, expected_rows, expected_decisions) in [
        (vec![&first, &again], 3, 2),
        (vec![&first, &further, &again], 7, 4),
        // A subset of an allowed column set is asked about again, in either order.
        (vec![&by_id, &by_name], 2, 4),
        (vec![&by_name, &by_id], 2, 4),
    ] {
        let branches: Vec<&str> = branches.into_iter().map(String::as_str).collect();
        let sql = branches.join(" UNION ALL ");
        let mut rows = 0;

        let counts =
            stack::count_proxy_requests([&token_post(), &format!("POST {policy_uri}")], || {
                rows = connect_as(WIDE_READER).query_row_count(&sql)
            });

        assert_eq!(rows, expected_rows, "{sql}");
        assert_eq!(
            counts,
            [1, expected_decisions],
            "{sql}: one token POST, and one AccessCatalog and one SelectFromColumns POST for each \
             table whose column set no earlier pushdown was allowed"
        );
    }
}

/// Scenario: OPA decides Iceberg and generic tables under the Lakekeeper kind
/// Scenario: The OPA policy decides a live Exasol user's query
#[test]
fn opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind() {
    const VS: &str = "LK_OPA_GENERIC";
    const CONN: &str = "LK_OPA_GENERIC_CREDS";
    opa_setup();
    let ns = [E2E_NAMESPACE, "gt_opa"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "sales", "basic_partitioned", None);
    for relation in ["describe", "manage_grants"] {
        grant_on_vended_warehouse(ensure_authz_fixture().principal_id(&BRIDGE), relation);
    }
    // `describe` opens the catalog to both users, so only the table decision tells them apart.
    for (user, relation) in [
        (READER, "describe"),
        (READER, "select"),
        (WIDE_READER, "describe"),
    ] {
        grant_on_vended_warehouse(&format!("oidc~{}", trino_user(user)), relation);
    }
    let mut sys = exa_conn();
    let include = format!("{},GT_OPA__SALES", E2E_TABLE.to_uppercase());
    create_virtual_schema_with_password(
        &mut sys,
        &VsProps::new(VS, E2E_NAMESPACE)
            .with_catalog_conn_name(CONN)
            .with_catalog_kind("LAKEKEEPER")
            .with_property("TABLE_INCLUDE", &include),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &lakekeeper_connection_password(WAREHOUSE_VENDED, true)
            .with_opa_check(TEMPLATE, OPA_BRIDGE_POLICY_URI_INTERNAL),
    );
    for (user, _) in [READER, WIDE_READER] {
        sys.execute(&format!("GRANT SELECT ON SCHEMA {VS} TO {user}"));
    }
    let iceberg = format!("SELECT COUNT(*) FROM {}", virtual_table(VS, E2E_TABLE));
    let generic = format!("SELECT COUNT(*) FROM {VS}.GT_OPA__SALES");
    let iceberg_name = format!("{E2E_NAMESPACE}.{E2E_TABLE}");
    let generic_name = format!("{E2E_NAMESPACE}.gt_opa.sales");

    let mut reader = connect_as(READER);
    assert_eq!(reader.query_scalar_i64(&iceberg), SEED_TOTAL_ROWS as i64);
    assert_eq!(reader.query_scalar_i64(&generic), 6);
    for (sql, table) in [(&iceberg, &iceberg_name), (&generic, &generic_name)] {
        // `COUNT(*)` reads no column.
        let message = assert_refused_for(WIDE_READER, sql, &denial(table, &[]));
        assert!(message.contains("denies SelectFromColumns"), "{message}");
    }
}
