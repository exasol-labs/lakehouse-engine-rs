use super::*;
use crate::adapter::virtual_table::test_support::virtual_table;
use crate::permission::PolicyFields;
use crate::permission::test_support::{lakekeeper, opa, parsed, user_error};

fn bearer() -> ConnectionCreds {
    ConnectionCreds {
        token: Some("tok".into()),
        ..ConnectionCreds::default()
    }
}

fn gate(fields: PolicyFields<'_>) -> PermissionGate {
    let Ok(PermissionCheck::Enforced(gate)) = parsed(fields).check_for(|| Some("ALICE".into()))
    else {
        panic!("the check must be enforced");
    };
    gate
}

/// Scenario: A CONNECTION without permission_check leaves every request unchanged and contacts no management API
#[test]
fn an_absent_permission_check_is_off_and_compiles_nothing() {
    let settings = parsed(PolicyFields {
        permission_check: None,
        opa_policy_uri: Some("not a url"),
        opa_row_filters_uri: Some("not a url"),
        ..lakekeeper("{{ user ")
    });

    let check = settings.check_for(|| panic!("an off check never reads the user"));

    assert!(matches!(check, Ok(PermissionCheck::Off)));
}

/// Scenario: The check is accepted only for an Iceberg REST catalog URI that ends in /catalog
#[test]
fn each_mode_needs_the_iceberg_rest_or_the_lakekeeper_kind() {
    for (fields, mode) in [
        (lakekeeper("{{ user }}"), "LAKEKEEPER"),
        (opa("{{ user }}"), "OPA_TRINO"),
    ] {
        let settings = parsed(fields);
        let under = |kind| settings.require_connection(kind, "http://lk/catalog", &bearer());

        for kind in [CatalogKind::IcebergRest, CatalogKind::Lakekeeper] {
            assert!(under(kind).is_ok(), "{mode} {kind:?}");
        }
        for kind in [
            CatalogKind::UnityCatalogNative,
            CatalogKind::Glue,
            CatalogKind::DirectStorage,
        ] {
            assert_eq!(
                user_error(under(kind)),
                format!(
                    "permission_check = '{mode}' requires the Iceberg REST or the LAKEKEEPER \
                     catalog kind"
                )
            );
        }
    }
}

#[test]
fn lakekeeper_needs_a_catalog_uri_and_opa_needs_a_bearer() {
    let needs = |fields, uri, creds: &ConnectionCreds| {
        parsed(fields).require_connection(CatalogKind::IcebergRest, uri, creds)
    };
    let none = ConnectionCreds::default();

    needs(lakekeeper("{{ user }}"), "http://lk/catalog", &none).unwrap();
    needs(opa("{{ user }}"), "http://rest/api", &bearer()).unwrap();
    assert!(needs(lakekeeper("{{ user }}"), "http://lk/api", &bearer()).is_err());
    let message = user_error(needs(opa("{{ user }}"), "http://lk/catalog", &none));
    assert!(
        message.contains("'token'") && message.contains("'client_id'"),
        "{message}"
    );
}

/// The virtual tables `a.t`, `b.u`, and `c.v`.
fn tables() -> [VirtualTable; 3] {
    ["a.t", "b.u", "c.v"].map(|source| {
        virtual_table(&source.replace('.', "_").to_uppercase())
            .identifier(source)
            .build()
    })
}

fn decisions(allowed: &[(&str, bool)]) -> Vec<TableReadDecision> {
    allowed
        .iter()
        .map(|(table, allowed)| TableReadDecision {
            table: table.to_string(),
            allowed: *allowed,
        })
        .collect()
}

/// Scenario: A denied table refuses the whole query
#[test]
fn a_denial_names_the_user_the_principal_and_each_denied_table_once() {
    let [t, u, v] = tables();
    let read = |table, columns: &[&'static str]| TableRead {
        table,
        columns: columns.to_vec(),
    };
    let asked = [
        read(&t, &["Id"]),
        read(&u, &["Id", "Secret"]),
        read(&u, &["Id", "Secret"]),
        read(&v, &[]),
    ];
    let decided = decisions(&[("a.t", true), ("b.u", false)]);

    for (fields, identity, denied) in [
        (
            lakekeeper("lk~{{ user }}"),
            "the Lakekeeper principal 'lk~ALICE'",
            "may not read b.u, c.v. Why.",
        ),
        (
            opa("lk~{{ user }}"),
            "the Trino user 'lk~ALICE'",
            "may not read b.u (columns id, secret), c.v (no column). Why.",
        ),
    ] {
        let message = user_error(gate(fields).admissions(&asked, &decided, "Why."));

        for part in ["'ALICE'", identity, denied] {
            assert!(message.contains(part), "needs {part}: {message}");
        }
    }
}

#[test]
fn an_allowed_check_admits_what_its_policy_decided() {
    let [t, u, _] = tables();
    let asked = [
        TableRead {
            table: &t,
            columns: vec!["Id", "Secret"],
        },
        TableRead {
            table: &u,
            columns: vec![],
        },
    ];
    let decided = decisions(&[("a.t", true), ("b.u", true)]);
    let admitted = |fields| gate(fields).admissions(&asked, &decided, "Why.").unwrap();

    assert_eq!(
        admitted(lakekeeper("{{ user }}")),
        [
            ("a.t".to_string(), Admission::WholeTable),
            ("b.u".to_string(), Admission::WholeTable),
        ]
    );
    assert_eq!(
        admitted(opa("{{ user }}")),
        [
            (
                "a.t".to_string(),
                Admission::Columns(vec!["Id".to_string(), "Secret".to_string()])
            ),
            ("b.u".to_string(), Admission::Columns(vec![])),
        ],
        "OPA admits the columns it was asked about, spelled as the source spells them"
    );
}
