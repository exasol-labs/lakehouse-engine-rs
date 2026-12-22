use super::*;
use crate::permission::test_support::lakekeeper;
use iceberg::TableIdent;

fn namespace(name: &str) -> NamespaceIdent {
    NamespaceIdent::from_strs(name.split('.')).unwrap()
}

fn access() -> ExportAccess {
    let settings = PermissionSettings::parse(lakekeeper("oidc~{{ user | lower }}")).unwrap();
    ExportAccess::of(&settings, "sentinel-password", || Some("ALICE".into()))
        .unwrap()
        .expect("the check is on")
}

#[test]
fn a_new_table_is_checked_on_its_namespace_or_the_nearest_existing_parent() {
    let cases = [
        (&[][..], LakekeeperCheck::CreateTableIn(namespace("a.b.c"))),
        (
            &["a.b.c"],
            LakekeeperCheck::CreateNamespaceIn(namespace("a.b")),
        ),
        (
            &["a.b", "a.b.c"],
            LakekeeperCheck::CreateNamespaceIn(namespace("a")),
        ),
        (
            &["a", "a.b", "a.b.c"],
            LakekeeperCheck::CreateNamespaceInWarehouse,
        ),
    ];

    for (missing, expected) in cases {
        let missing: Vec<_> = missing.iter().map(|level| namespace(level)).collect();
        assert_eq!(
            creation_check(&namespace("a.b.c"), &missing),
            expected,
            "{missing:?}"
        );
    }
}

#[test]
fn a_denial_names_the_user_the_principal_the_action_and_the_target() {
    let table = TableIdent::from_strs(["a", "b", "t"]).unwrap();
    for (check, action) in [
        (
            LakekeeperCheck::CommitToTable(table),
            "commit on table a.b.t",
        ),
        (
            LakekeeperCheck::CreateTableIn(namespace("a.b")),
            "create_table on namespace a.b",
        ),
        (
            LakekeeperCheck::CreateNamespaceIn(namespace("a")),
            "create_namespace on namespace a",
        ),
        (
            LakekeeperCheck::CreateNamespaceInWarehouse,
            "create_namespace on warehouse wh",
        ),
    ] {
        let message = access().denial(&check, "wh").to_string();

        for part in ["user 'ALICE'", "principal 'oidc~alice'", action] {
            assert!(message.contains(part), "needs {part}: {message}");
        }
    }
}

#[test]
fn a_check_that_is_off_reads_no_user() {
    let access = ExportAccess::of(&PermissionSettings::Off, "", || {
        panic!("an off check never reads the user")
    });

    assert!(access.is_ok_and(|access| access.is_none()));
}
