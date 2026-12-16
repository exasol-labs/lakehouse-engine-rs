use super::super::test_support::{
    UNREACHABLE_CATALOG, adapter_request, endpoint_storage, involved_table_json, statement_over,
    test_context, with_identifier_notes,
};
use super::*;
use crate::adapter::catalog_kind::CatalogKind;
use crate::adapter::permission::{PermissionSettings, PolicyFields};
use crate::types::exasol_type::ExasolType;

fn lakekeeper_check() -> PermissionCheck {
    let fields = PolicyFields {
        permission_check: Some("LAKEKEEPER"),
        user_mapping: Some("oidc~{{ user }}"),
        ..PolicyFields::default()
    };
    PermissionSettings::parse(fields)
        .unwrap()
        .check_for(|| Some("ALICE".into()))
        .unwrap()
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

        let err = admit_tables(&adapter_request(&request), &statement, &lakekeeper_check())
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
async fn an_enforced_check_reads_no_table_that_no_check_admitted() {
    let statement = statement_over(
        CatalogKind::DirectStorage,
        "s3://warehouse",
        endpoint_storage(UNREACHABLE_CATALOG),
    );
    let check = lakekeeper_check();
    let context = test_context();
    let resolver = TableScanResolver::new(&statement, &check, &context);

    let err = resolver
        .resolve("events", None, &InvolvedColumns::default())
        .await
        .expect_err("a table no check admitted must not be read");

    assert!(
        err.to_string().contains("did not cover table 'events'"),
        "{err}"
    );
}
