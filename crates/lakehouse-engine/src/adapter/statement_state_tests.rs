use super::*;
use crate::adapter::catalog_kind::CatalogKind;
use crate::adapter::permission::{Admission, PolicyFields};
use crate::adapter::properties::Check;
use crate::adapter::pushdown::test_support::{
    UNREACHABLE_CATALOG, adapter_request, endpoint_storage, involved_table_json,
    resolved_connection, statement_over, unauthenticated_creds, with_identifier_notes,
};
use crate::types::exasol_type::ExasolType;
use serde_json::Value as Json;

fn built(value: u32) -> impl FnOnce() -> Result<u32, String> {
    move || Ok(value)
}

fn lakekeeper_settings() -> PermissionSettings {
    let fields = PolicyFields {
        permission_check: Some("LAKEKEEPER"),
        user_mapping: Some("oidc~{{ user }}"),
        ..PolicyFields::default()
    };
    PermissionSettings::parse(fields).unwrap()
}

#[tokio::test]
async fn a_malformed_identifier_anywhere_in_the_request_is_refused_by_its_kinds_rule_first() {
    // Under Iceberg REST, an enforced check sends a batch-check to the unreachable catalog, which
    // fails with a transport error, so a refusal naming the identifier was decided before it.
    let rules = [
        "namespace.table",
        "catalog.schema.table",
        "first-level directory",
    ];
    for (kind, address, identifiers, rule) in [
        (
            CatalogKind::IcebergRest,
            UNREACHABLE_CATALOG,
            ["db.t", "malformed"],
            rules[0],
        ),
        (
            CatalogKind::UnityCatalogNative,
            UNREACHABLE_CATALOG,
            ["cat.sch.t", "orders"],
            rules[1],
        ),
        (
            CatalogKind::DirectStorage,
            "s3://warehouse",
            ["events", "sub/dir"],
            rules[2],
        ),
    ] {
        let statement = statement_over(kind, address, endpoint_storage(UNREACHABLE_CATALOG));
        let id = [("ID", ExasolType::decimal(18, 0))];
        let request = with_identifier_notes(
            serde_json::json!({
                "involvedTables": [involved_table_json("A", &id), involved_table_json("B", &id)],
                "pushdownRequest": {"selectListDataTypes": []},
            }),
            &[("A", identifiers[0]), ("B", identifiers[1])],
        );

        let check = lakekeeper_settings()
            .check_for(|| Some("ALICE".into()))
            .unwrap();
        let err = statement
            .admit(adapter_request(&request), &check)
            .await
            .err()
            .unwrap_or_else(|| panic!("{kind:?}: a malformed identifier must be refused"));

        let message = err.to_string();
        assert!(
            message.contains(&format!("'{}'", identifiers[1])),
            "{kind:?}: the refusal must name the identifier it could not resolve: {message}"
        );
        for other in rules {
            assert_eq!(
                message.contains(other),
                other == rule,
                "{kind:?}: only the kind's own identifier rule judges it: {message}"
            );
        }
    }
}

#[tokio::test]
async fn a_kind_that_runs_no_check_admits_no_table_so_none_is_read() {
    let mut connection = resolved_connection(
        CatalogKind::DirectStorage,
        "s3://warehouse",
        endpoint_storage(UNREACHABLE_CATALOG),
        unauthenticated_creds(),
    );
    connection.permission = lakekeeper_settings();
    let props = VsProperties::parse(&Json::Null, Check::Lenient).unwrap();
    let statement = StatementCatalog::open(connection, &props, None).unwrap();
    let id = [("ID", ExasolType::decimal(18, 0))];
    let request = with_identifier_notes(
        serde_json::json!({
            "involvedTables": [involved_table_json("EVENTS", &id)],
            "pushdownRequest": {"selectListDataTypes": []},
        }),
        &[("EVENTS", "events")],
    );
    let check = lakekeeper_settings()
        .check_for(|| Some("ALICE".into()))
        .unwrap();
    statement
        .admit(adapter_request(&request), &check)
        .await
        .unwrap();

    let err = statement
        .loaded_table(&TableIdentifier::iceberg("events"))
        .await
        .err()
        .expect("a table no check admitted must not be read");

    assert!(
        err.to_string().contains("did not cover table 'events'"),
        "{err}"
    );
}

#[tokio::test]
async fn a_kind_that_applies_no_row_filter_refuses_a_row_filtered_check() {
    let opa = || {
        PermissionSettings::parse(PolicyFields {
            permission_check: Some("OPA_TRINO"),
            user_mapping: Some("{{ user }}"),
            opa_policy_uri: Some("http://opa:8181/v1/data/trino/allow"),
            opa_row_filters_uri: Some("http://opa:8181/v1/data/trino/rowFilters"),
            ..PolicyFields::default()
        })
        .unwrap()
    };
    let mut connection = resolved_connection(
        CatalogKind::DirectStorage,
        "s3://warehouse",
        endpoint_storage(UNREACHABLE_CATALOG),
        unauthenticated_creds(),
    );
    connection.permission = opa();
    let props = VsProperties::parse(&Json::Null, Check::Lenient).unwrap();
    let statement = StatementCatalog::open(connection, &props, None).unwrap();
    let id = [("ID", ExasolType::decimal(18, 0))];
    let request = with_identifier_notes(
        serde_json::json!({
            "involvedTables": [involved_table_json("EVENTS", &id)],
            "pushdownRequest": {"selectListDataTypes": []},
        }),
        &[("EVENTS", "events")],
    );
    let check = opa().check_for(|| Some("ALICE".into())).unwrap();

    let err = statement
        .admit(adapter_request(&request), &check)
        .await
        .expect_err("a kind without row filters must not read a row-filtered table");

    let message = err.to_string();
    assert!(
        message.contains("applies no row filter") && message.contains("'events'"),
        "{message}"
    );
}

#[test]
fn a_second_virtual_schema_name_misses_the_state() {
    let states = StatementStates::<u32>::new();

    let first_a = states.get_or_build("A", built(1)).unwrap();
    let second_a = states.get_or_build("A", built(2)).unwrap();
    let b = states.get_or_build("B", built(3)).unwrap();

    assert!(
        Arc::ptr_eq(&first_a, &second_a),
        "A's second lookup reuses A's state"
    );
    assert_eq!((*first_a, *second_a, *b), (1, 1, 3));
    assert!(!Arc::ptr_eq(&first_a, &b), "B builds a state of its own");
}

#[test]
fn a_failed_build_is_not_kept() {
    let states = StatementStates::<u32>::new();

    let failed = states.get_or_build("A", || Err("unreachable catalog".to_string()));
    let retried = states.get_or_build("A", built(5)).unwrap();

    assert_eq!(failed, Err("unreachable catalog".to_string()));
    assert_eq!(*retried, 5, "the lookup after a failed build builds again");
}

#[test]
fn a_pushdown_reuses_only_an_identical_allowed_column_set() {
    let columns =
        |names: &[&str]| Admission::Columns(names.iter().map(|n| n.to_string()).collect());
    let mut admitted = HashMap::new();
    record_admissions(
        &mut admitted,
        vec![
            ("a.cols".into(), columns(&["id", "name"])),
            ("a.none".into(), columns(&[])),
            ("a.whole".into(), Admission::WholeTable),
        ],
    );
    record_admissions(&mut admitted, vec![("a.cols".into(), columns(&["amount"]))]);

    for (table, read, expected) in [
        ("a.new", &[][..], true),
        ("a.new", &["id"], true),
        ("a.cols", &["id", "name"], false),
        ("a.cols", &["amount"], false),
        ("a.cols", &["id"], true),
        ("a.cols", &["id", "name", "secret"], true),
        ("a.cols", &["name", "secret"], true),
        ("a.cols", &[], true),
        ("a.none", &[], false),
        ("a.none", &["id"], true),
        ("a.whole", &[], false),
        ("a.whole", &["id", "secret"], false),
    ] {
        assert_eq!(
            needs_check(admitted.get(table), read),
            expected,
            "{table} read {read:?}"
        );
    }
}
