//! The OPA permission check against the stack's OPA, whose policy wraps the Lakekeeper bridge, and
//! the OPA fixture tables through a virtual schema that checks nothing.

use std::sync::OnceLock;

use serde_json::{Value, json};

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
use crate::common::lakekeeper_generic::{
    ensure_namespace, register_generic_table, write_object_under,
};
use crate::common::opa_fixture::{
    CONN_OPA, OPA_ALLOWED, OPA_BRIDGE_POLICY_URI_INTERNAL, OPA_COLUMNS, OPA_DENIED,
    OPA_DENIED_COLUMN, OPA_DENIED_MIXED, OPA_FILTERED, OPA_NAMESPACE, OPA_POLICY_URI_INTERNAL,
    OPA_PROBE_TRINO_USER, OPA_ROW_FILTERS_URI_INTERNAL, VS_OPA, ensure_opa_virtual_schema,
    opa_rows, set_probe_row_filters,
};
use crate::common::raw_parquet::delete_fixture_prefix;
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
    // The CONNECTION also sets `opa_row_filters_uri`, so a filter would drop rows.
    let filtered = format!(
        "SELECT COUNT(*) FROM {}",
        virtual_table(VS_OPA, OPA_FILTERED)
    );
    assert_eq!(conn.query_scalar_i64(&filtered), 6, "{filtered}");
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
/// Scenario: A file table is permission-checked as a generic table
/// Scenario: An ADLS file table under a row filter is refused
/// Scenario: A filter on a file attribute drops files before the scan
#[test]
fn opa_check_decides_iceberg_and_generic_tables_under_the_lakekeeper_kind() {
    const VS: &str = "LK_OPA_GENERIC";
    const CONN: &str = "LK_OPA_GENERIC_CREDS";
    opa_setup();
    let ns = [E2E_NAMESPACE, "gt_opa"];
    ensure_namespace(WAREHOUSE_VENDED, &ns);
    delta_generic(&ns, "sales", "basic_partitioned", None);
    let files = register_generic_table(WAREHOUSE_VENDED, &ns, "opa_files", "pdf", None);
    delete_fixture_prefix(&files);
    for key in ["public/a.pdf", "private/b.pdf"] {
        write_object_under(&files, key, key);
    }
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
    let include = format!(
        "{},GT_OPA__SALES,GT_OPA__OPA_FILES",
        E2E_TABLE.to_uppercase()
    );
    create_virtual_schema_with_password(
        &mut sys,
        &VsProps::new(VS, E2E_NAMESPACE)
            .with_catalog_conn_name(CONN)
            .with_catalog_kind("LAKEKEEPER")
            .with_property("TABLE_INCLUDE", &include),
        LAKEKEEPER_CATALOG_URI_INTERNAL,
        &lakekeeper_connection_password(WAREHOUSE_VENDED, true)
            .with_opa_check(TEMPLATE, OPA_BRIDGE_POLICY_URI_INTERNAL)
            .with_field("opa_row_filters_uri", OPA_ROW_FILTERS_URI_INTERNAL),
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

    // The row filter drops the private file at plan time, so the scan signs no URL for it.
    let file_sql = format!("SELECT FILE_PATH, FILE_URL FROM {VS}.GT_OPA__OPA_FILES");
    let rows = reader.query_columns(&file_sql);
    assert_eq!(rows[0], [json!("public/a.pdf")], "{rows:?}");
    let pushed = explain_virtual_sql(&mut reader, &file_sql);
    assert!(
        pushed.contains("public/a.pdf") && !pushed.contains("private/b.pdf"),
        "{pushed}"
    );
    let message = assert_refused_for(
        WIDE_READER,
        &format!("SELECT COUNT(*) FROM {VS}.GT_OPA__OPA_FILES"),
        // The row filter reads `file_path`, so the policy decides that column too.
        &denial(&format!("{E2E_NAMESPACE}.gt_opa.opa_files"), &["file_path"]),
    );
    assert!(message.contains("denies SelectFromColumns"), "{message}");
}

const VS_FILTERED: &str = "LK_OPA_FILTERED";
const CONN_FILTERED: &str = "LK_OPA_FILTERED_CREDS";
const VS_FILTERED_PROXY: &str = "LK_OPA_FILTERED_PROXY";
const VS_UNFILTERED_PROXY: &str = "LK_OPA_UNFILTERED_PROXY";
/// Native copies of `filtered`, of its `EU` rows, and of `allowed`.
const NATIVE_SCHEMA: &str = "LK_OPA_NATIVE";

/// The policy filters this user's reads of `filtered` with `region = 'EU'`.
const ROW_READER: ExasolUser = ("LK_OPA_ROW_READER", "LkOpaRowReader2026x");
/// The policy filters this user's reads of `filtered` with `secret = 's-1'` and denies `secret`.
const SECRET_FILTERED: ExasolUser = ("LK_OPA_SECRET_FILTERED", "LkOpaSecretFiltered2026x");
/// The policy filters this user's reads of `filtered` with what [`set_probe_row_filters`] set.
const PROBE: ExasolUser = ("LK_OPA_PROBE", "LkOpaProbe2026x");
const FILTERED_USERS: [ExasolUser; 3] = [ROW_READER, SECRET_FILTERED, PROBE];

fn filtered_password(row_filters_uri: &str) -> CatalogConnectionPassword {
    checked_password(OPA_POLICY_URI_INTERNAL).with_field("opa_row_filters_uri", row_filters_uri)
}

/// The rule of `scripts/opa/lakehouse/row_filters.rego` named `rule`.
fn row_filters_rule(rule: &str) -> String {
    let package = OPA_ROW_FILTERS_URI_INTERNAL
        .strip_suffix("/rowFilters")
        .expect("the row filters are the package's rule `rowFilters`");
    format!("{package}/{rule}")
}

fn row_filter_setup() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        opa_setup();
        let mut sys = exa_conn();
        recreate_users(&mut sys, &FILTERED_USERS);
        create_virtual_schema_with_password(
            &mut sys,
            &VsProps::new(VS_FILTERED, OPA_NAMESPACE).with_catalog_conn_name(CONN_FILTERED),
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            &filtered_password(OPA_ROW_FILTERS_URI_INTERNAL),
        );
        for user in FILTERED_USERS {
            for vs in [VS_FILTERED, VS_CHECKED, VS_SWAPPED] {
                sys.execute(&format!("GRANT SELECT ON SCHEMA {vs} TO {}", user.0));
            }
            grant_only(
                user,
                &[select_table(OPA_FILTERED), select_table(OPA_ALLOWED)],
            );
        }
        sys.execute(&format!("DROP SCHEMA IF EXISTS {NATIVE_SCHEMA} CASCADE"));
        sys.execute(&format!("CREATE SCHEMA {NATIVE_SCHEMA}"));
        let filtered = virtual_table(VS_OPA, OPA_FILTERED);
        for (native, source) in [
            ("FILTERED", filtered.clone()),
            ("FILTERED_EU", format!("{filtered} WHERE region = 'EU'")),
            ("ALLOWED", virtual_table(VS_OPA, OPA_ALLOWED)),
        ] {
            sys.execute(&format!(
                "CREATE TABLE {NATIVE_SCHEMA}.{native} AS SELECT * FROM {source}"
            ));
        }
    });
}

/// The ids of `filtered` that `user` reads through `vs`.
fn filtered_ids(user: ExasolUser, vs: &str) -> Vec<Vec<String>> {
    sorted_rows(&mut connect_as(user), &select(&["id"], vs, OPA_FILTERED))
}

fn ids(ids: &[u32]) -> Vec<Vec<String>> {
    ids.iter().map(|id| vec![id.to_string()]).collect()
}

/// Scenario: Row filters restrict the rows of every pushdown shape
#[test]
fn opa_row_filters_restrict_every_query_shape() {
    row_filter_setup();
    let shapes = [
        "SELECT id FROM {t}",
        "SELECT * FROM {t}",
        "SELECT COUNT(*), SUM(score) FROM {t}",
        "SELECT active, COUNT(*) FROM {t} GROUP BY active",
        "SELECT COUNT(DISTINCT active) FROM {t}",
        "SELECT DISTINCT active FROM {t}",
        "SELECT id FROM {t} ORDER BY id LIMIT 2",
        "SELECT id FROM {t} LIMIT 3",
        // The scan declines a LIKE over a DOUBLE, so Exasol's qualified wrapper applies it.
        "SELECT id FROM {t} WHERE score LIKE '1%'",
        "SELECT COUNT(DISTINCT id), COUNT(DISTINCT active) FROM {t}",
        "SELECT t.id, a.name FROM {t} t JOIN {a} a ON t.id = a.id",
        "SELECT a.id, t.region FROM {a} a LEFT JOIN {t} t ON a.id = t.id",
        "SELECT t.id, a.name FROM {t} t LEFT JOIN {a} a ON t.id = a.id",
        "SELECT x.id, y.score FROM {t} x JOIN {t} y ON x.id = y.id",
        "SELECT id FROM {t} WHERE id < 3 UNION ALL SELECT id FROM {t} WHERE id > 2",
    ];

    for shape in shapes {
        let over = |t: &str, a: &str| shape.replace("{t}", t).replace("{a}", a);
        let checked = over(
            &virtual_table(VS_FILTERED, OPA_FILTERED),
            &virtual_table(VS_FILTERED, OPA_ALLOWED),
        );
        let native = over(
            &format!("{NATIVE_SCHEMA}.FILTERED_EU"),
            &format!("{NATIVE_SCHEMA}.ALLOWED"),
        );
        let expected = sorted_rows(&mut exa_conn(), &native);
        assert!(
            !expected.is_empty(),
            "{shape}: the native copy returns rows"
        );

        assert_eq!(
            sorted_rows(&mut connect_as(ROW_READER), &checked),
            expected,
            "{shape}"
        );
        let pushdown = explain_virtual_sql(&mut connect_as(ROW_READER), &checked);
        assert!(
            pushdown.contains("''EU''"),
            "{shape}: the row filter is in the pushdown SQL: {pushdown}"
        );
    }
}

/// Scenario: Several row filters combine with AND, and an empty list restricts nothing
/// Scenario: Row filters restrict the rows of every pushdown shape
/// Scenario: OPA decides every table before the statement first reads it
#[test]
fn opa_row_filters_combine_with_and_and_an_empty_list_filters_nothing() {
    row_filter_setup();
    let count = |vs: &str| {
        let sql = format!("SELECT COUNT(*) FROM {}", virtual_table(vs, OPA_FILTERED));
        connect_as(PROBE).query_scalar_i64(&sql)
    };
    let pushdown = |vs: &str, conn: &str| {
        let sql = format!(
            "SELECT id FROM {} WHERE id > 1",
            virtual_table(vs, OPA_FILTERED)
        );
        explain_virtual_sql(&mut connect_as(PROBE), &sql)
            .replace(conn, CONN_CHECKED)
            .replace(vs, VS_CHECKED)
    };

    set_probe_row_filters(json!([
        {"expression": "region = 'EU'"},
        {"expression": "id > 1"},
    ]));
    assert_eq!(filtered_ids(PROBE, VS_FILTERED), ids(&[2, 5]));

    set_probe_row_filters(json!([{"expression": "region = 'NOWHERE'"}]));
    assert_eq!(filtered_ids(PROBE, VS_FILTERED), ids(&[]));
    assert_eq!(count(VS_FILTERED), 0);

    let unfiltered = pushdown(VS_CHECKED, CONN_CHECKED);
    for result in [json!([]), Value::Null] {
        set_probe_row_filters(result.clone());
        assert_eq!(count(VS_FILTERED), 6, "{result}");
        assert_eq!(pushdown(VS_FILTERED, CONN_FILTERED), unfiltered, "{result}");
    }
    swap_connection(&filtered_password(&row_filters_rule("noRowFilters")));
    assert_eq!(count(VS_SWAPPED), 6, "an answer without result");
    assert_eq!(pushdown(VS_SWAPPED, CONN_SWAPPED), unfiltered);
}

/// Scenario: The supported expressions filter as a WHERE clause does
/// Scenario: Each Trino form runs as its Exasol form
#[test]
fn supported_row_filter_expressions_filter_as_a_where_clause() {
    row_filter_setup();
    // Past DataFusion's 50-level SQL parser limit, were each term a level.
    let any_of = (0..200)
        .map(|id| format!("id = {id}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let probe = format!("'{OPA_PROBE_TRINO_USER}'");
    let owner_is_probe = format!("owner = {probe}");
    let lower_owner_is_probe = format!("lower(owner) = {probe}");
    // The Trino filter, and the filter whose rows over the native copy it must return when that
    // differs from the Trino text.
    let filters: Vec<(&str, Option<&str>)> = vec![
        (any_of.as_str(), None),
        ("region = 'EU'", None),
        ("region <> 'EU'", None),
        ("score < 2.5", None),
        ("score <= 2.5", None),
        ("score > 2.5", None),
        ("score >= 2.5", None),
        ("score = 1.5e0", None),
        ("id = 1.0", None),
        ("id > -1 AND id < 3", None),
        ("active = TRUE", None),
        ("active", None),
        ("NOT active", None),
        ("region = 'US' OR score < 0", None),
        ("(region = 'EU' OR region = 'US') AND NOT (id = 1)", None),
        ("region IN ('EU', 'US')", None),
        ("region NOT IN ('EU', 'US')", None),
        ("id BETWEEN 2 AND 4", None),
        ("id NOT BETWEEN 2 AND 4", None),
        ("region IS NULL", None),
        ("region IS NOT NULL", None),
        ("region = NULL", None),
        ("region = ''", None),
        ("SECRET = 'x'", None),
        ("\"SECRET\" = 'x'", None),
        // LIKE
        ("secret LIKE 's-%'", None),
        ("secret NOT LIKE 's-%'", None),
        ("secret LIKE 's#-_' ESCAPE '#'", None),
        // String functions
        ("lower(region) = 'eu'", None),
        ("upper(lower(region)) = 'EU'", None),
        (
            "trim(BOTH 'E' FROM region) = 'U'",
            Some("TRIM(region, 'E') = 'U'"),
        ),
        ("length(secret) = 3", None),
        ("substr(secret, 3) = '1'", None),
        (
            "substring(secret FROM 3 FOR 1) = '5'",
            Some("SUBSTR(secret, 3, 1) = '5'"),
        ),
        ("replace(secret, 's-', '') = '3'", None),
        ("strpos(region, 'U') = 2", Some("INSTR(region, 'U') = 2")),
        (
            "position('U' IN region) = 2",
            Some("INSTR(region, 'U') = 2"),
        ),
        ("region || secret = 'EUs-1'", None),
        (
            "concat(region, '-', secret) = 'EU-s-5'",
            Some("region || '-' || secret = 'EU-s-5'"),
        ),
        // Arithmetic and CAST
        ("id + 1 = 3", None),
        ("id * 2 > 5", None),
        ("id / 4 = 0.5", None),
        ("id % 2 = 1", Some("MOD(id, 2) = 1")),
        ("-score < -2", None),
        ("abs(score) < 2", None),
        (
            "CAST(id AS varchar) = '2'",
            Some("CAST(id AS VARCHAR(2000000)) = '2'"),
        ),
        (
            "CAST(score AS integer) = 3",
            Some("CAST(score AS DECIMAL(18,0)) = 3"),
        ),
        ("CAST(seen AS date) = DATE '2024-01-01'", None),
        // CASE, COALESCE, NULLIF, if
        (
            "CASE WHEN score > 2 THEN 'high' ELSE 'low' END = 'high'",
            None,
        ),
        ("CASE region WHEN 'EU' THEN 1 ELSE 0 END = 0", None),
        ("coalesce(region, 'none') = 'none'", None),
        ("nullif(region, 'EU') IS NULL", None),
        (
            "if(active, id, 0) > 1",
            Some("CASE WHEN active THEN id ELSE 0 END > 1"),
        ),
        // Dates and timestamps
        ("joined = DATE '2024-02-29'", None),
        ("joined >= DATE '2024-01-31'", None),
        ("joined IN (DATE '2024-02-29', DATE '2023-12-31')", None),
        (
            "joined BETWEEN DATE '2024-01-01' AND DATE '2024-02-29'",
            None,
        ),
        ("seen = TIMESTAMP '2024-01-01 00:00:00.000001'", None),
        ("seen < TIMESTAMP '2024-01-01 00:00:00.000001'", None),
        ("seen >= DATE '2024-01-01'", None),
        (
            "seen >= TIMESTAMP '2024-01-01 09:00:00 +09:00'",
            Some("seen >= TIMESTAMP '2024-01-01 00:00:00'"),
        ),
        (
            "joined + INTERVAL '1' DAY = DATE '2024-03-01'",
            Some("ADD_DAYS(joined, 1) = DATE '2024-03-01'"),
        ),
        (
            "joined - INTERVAL '30' DAY < DATE '2024-01-15'",
            Some("ADD_DAYS(joined, -30) < DATE '2024-01-15'"),
        ),
        (
            "seen + INTERVAL '30' MINUTE = TIMESTAMP '2024-01-01 00:00:00'",
            Some("ADD_MINUTES(seen, 30) = TIMESTAMP '2024-01-01 00:00:00'"),
        ),
        (
            "date_add('week', 1, joined) = DATE '2024-03-07'",
            Some("ADD_WEEKS(joined, 1) = DATE '2024-03-07'"),
        ),
        (
            "date_diff('day', joined, DATE '2024-03-01') = 1",
            Some("DAYS_BETWEEN(DATE '2024-03-01', joined) = 1"),
        ),
        ("date_trunc('month', joined) = DATE '2024-01-01'", None),
        ("year(joined) = 2024", None),
        ("EXTRACT(MONTH FROM joined) = 2", None),
        ("joined < current_date", None),
        ("seen < current_timestamp", None),
        ("seen < localtimestamp", None),
        ("seen < now()", Some("seen < CURRENT_TIMESTAMP")),
        // A time window back from the statement's clock, as a policy writes one. It spans a century,
        // so every non-NULL fixture row stays inside it whatever the date of the run.
        (
            "joined > current_date - INTERVAL '36500' DAY",
            Some("joined > ADD_DAYS(CURRENT_DATE, -36500)"),
        ),
        (
            "seen > current_timestamp - INTERVAL '36500' DAY",
            Some("seen > ADD_DAYS(CURRENT_TIMESTAMP, -36500)"),
        ),
        (
            "seen > localtimestamp - INTERVAL '36500' DAY",
            Some("seen > ADD_DAYS(LOCALTIMESTAMP, -36500)"),
        ),
        (
            "seen > now() - INTERVAL '36500' DAY",
            Some("seen > ADD_DAYS(CURRENT_TIMESTAMP, -36500)"),
        ),
        // A date and a timestamp of one CASE, whose exact type the adapter does not prove.
        (
            "coalesce(joined, seen) >= TIMESTAMP '2024-02-29 00:00:00'",
            Some("COALESCE(joined, seen) >= TIMESTAMP '2024-02-29 00:00:00'"),
        ),
        // current_user is the mapped Trino user.
        ("owner = current_user", Some(owner_is_probe.as_str())),
        (
            "lower(owner) = current_user",
            Some(lower_owner_is_probe.as_str()),
        ),
    ];

    for (filter, oracle) in filters {
        let native = format!(
            "SELECT id FROM {NATIVE_SCHEMA}.FILTERED WHERE {}",
            oracle.unwrap_or(filter)
        );
        let expected = sorted_rows(&mut exa_conn(), &native);

        set_probe_row_filters(json!([{ "expression": filter }]));

        assert_eq!(filtered_ids(PROBE, VS_FILTERED), expected, "{filter}");
    }
}

/// Scenario: A row filter the adapter cannot apply refuses the query
#[test]
fn an_unsupported_row_filter_refuses_the_query() {
    row_filter_setup();
    let sql = select(&["id"], VS_FILTERED, OPA_FILTERED);

    // The parser's unit tests cover every construct; these prove that a refusal reaches the user.
    for (filter, fault) in [
        (
            "split_part(region, '-', 1) = 'EU'",
            "the function split_part",
        ),
        ("nope = 1", "names no declared column 'nope'"),
    ] {
        set_probe_row_filters(json!([{ "expression": filter }]));

        let message = error_text(&connect_as(PROBE).try_execute(&sql), filter);

        for part in [
            "Exasol user 'LK_OPA_PROBE'",
            &opa_table(OPA_FILTERED),
            "opa_row_filters_uri",
            fault,
        ] {
            assert!(
                message.contains(part),
                "{filter}: needs {part:?}: {message}"
            );
        }
        assert!(!message.contains(filter), "{filter}: {message}");
    }
}

/// Scenario: A row-filter answer the adapter cannot read refuses the query
#[test]
fn an_unreadable_row_filter_answer_refuses_the_query() {
    row_filter_setup();
    let unreadable = row_filters_rule("rowFiltersUnreadable");
    let closed = format!("{}/v1/data/rowFilters", stack::closed_proxy_url_internal());
    let sql = select(&["id"], VS_SWAPPED, OPA_ALLOWED);

    for (row_filters_uri, parts) in [
        (
            unreadable.as_str(),
            &["HTTP 200", "neither an array nor null", "region = 'EU'"][..],
        ),
        (closed.as_str(), &["could not be completed"]),
    ] {
        swap_connection(&filtered_password(row_filters_uri));

        let message = error_text(&connect_as(READER).try_execute(&sql), row_filters_uri);

        let named = format!("opa_row_filters_uri '{row_filters_uri}'");
        let table = opa_table(OPA_ALLOWED);
        let user = "Exasol user 'LK_OPA_READER'";
        for part in parts.iter().copied().chain([named.as_str(), &table, user]) {
            assert!(message.contains(part), "needs {part:?}: {message}");
        }
        assert_no_secret_or_token(&message);
    }
}

/// Scenario: A row filter that names another identity refuses the query
#[test]
fn a_row_filter_for_another_identity_refuses_the_query() {
    row_filter_setup();
    let eu = |identity: Value| json!([{"expression": "region = 'EU'", "identity": identity}]);

    for identity in [json!(trino_user(PROBE)), Value::Null] {
        set_probe_row_filters(eu(identity.clone()));
        assert_eq!(
            filtered_ids(PROBE, VS_FILTERED),
            ids(&[1, 2, 5]),
            "{identity}"
        );
    }

    set_probe_row_filters(eu(json!(trino_user(ROW_READER))));
    let sql = select(&["id"], VS_FILTERED, OPA_FILTERED);
    let message = error_text(&connect_as(PROBE).try_execute(&sql), &sql);
    for part in [
        opa_table(OPA_FILTERED).as_str(),
        "only as the querying user",
    ] {
        assert!(message.contains(part), "needs {part:?}: {message}");
    }
}

/// Scenario: A row filter's columns join the table's SelectFromColumns column set
/// Scenario: The adapter sends Trino's authorization input for reading a table
#[test]
fn a_row_filters_columns_join_the_select_from_columns_set() {
    row_filter_setup();
    let t = virtual_table(VS_FILTERED, OPA_FILTERED);

    // The policy denies this user `secret`, which their own row filter reads.
    for (sql, asked) in [
        (format!("SELECT id FROM {t}"), &["id", "secret"][..]),
        (format!("SELECT COUNT(*) FROM {t}"), &["secret"]),
    ] {
        assert_refused(SECRET_FILTERED, &sql, &[(OPA_FILTERED, asked)]);
    }

    set_probe_row_filters(json!([{"expression": "secret = 'x'"}]));
    assert_eq!(filtered_ids(PROBE, VS_FILTERED), ids(&[4]));
}

/// Scenario: The adapter asks OPA for each table's row filters with Trino's input
/// Scenario: OPA decides every table before the statement first reads it
#[test]
fn opa_row_filters_are_asked_once_per_table_with_trinos_input() {
    row_filter_setup();
    create_proxy_virtual_schema();
    let row_filters_uri = via_proxy(OPA_ROW_FILTERS_URI_INTERNAL);
    assert_resolves_only_through_proxy(url_host(&row_filters_uri));
    let policy_uri = via_proxy(OPA_POLICY_URI_INTERNAL);
    let mut sys = exa_conn();
    for (vs, conn, password) in [
        (
            VS_FILTERED_PROXY,
            "LK_OPA_FILTERED_PROXY_CREDS",
            checked_password(&policy_uri)
                .with_field("opa_row_filters_uri", row_filters_uri.as_str()),
        ),
        (
            VS_UNFILTERED_PROXY,
            "LK_OPA_UNFILTERED_PROXY_CREDS",
            checked_password(&policy_uri),
        ),
    ] {
        create_virtual_schema_with_password(
            &mut sys,
            &VsProps::new(vs, OPA_NAMESPACE).proxied(conn),
            &proxy_catalog_uri(),
            &password.via_proxy(),
        );
        sys.execute(&format!("GRANT SELECT ON SCHEMA {vs} TO {}", ROW_READER.0));
    }
    let filters_post = format!("POST {row_filters_uri}");
    let decision_post = format!("POST {policy_uri}");
    // The rows, the GetRowFilters POSTs, the decision POSTs, and whether the first GetRowFilters
    // POST precedes the first decision POST.
    let asked = |vs: &str, shape: &str| {
        let sql = shape
            .replace("{t}", &virtual_table(vs, OPA_FILTERED))
            .replace("{a}", &virtual_table(vs, OPA_ALLOWED));
        let mut rows = 0;
        let log = stack::proxy_log_during(|| rows = connect_as(ROW_READER).query_row_count(&sql));
        let first = |request: &str| log.find(request).unwrap_or(usize::MAX);
        (
            rows,
            stack::request_count(&log, &filters_post),
            stack::request_count(&log, &decision_post),
            first(&filters_post) < first(&decision_post),
        )
    };

    // Both `filtered` branches read `[id, region]`, the second through its row filter only, so
    // only the first asks for a decision: one AccessCatalog and one SelectFromColumns per table.
    for (shape, expected_rows, filter_requests, decisions) in [
        ("SELECT x.id FROM {t} x JOIN {t} y ON x.id = y.id", 3, 1, 2),
        (
            "SELECT id FROM {t} WHERE id < 3 UNION ALL SELECT id FROM {t} WHERE id > 2 \
             UNION ALL SELECT id FROM {a}",
            7,
            2,
            4,
        ),
    ] {
        assert_eq!(
            asked(VS_FILTERED_PROXY, shape),
            (expected_rows, filter_requests, decisions, true),
            "{shape}: the rows, one GetRowFilters POST per table, the decision POSTs, and \
             GetRowFilters first"
        );
        assert_eq!(
            asked(VS_UNFILTERED_PROXY, shape).1,
            0,
            "{shape}: no GetRowFilters POST without opa_row_filters_uri"
        );
    }
}
