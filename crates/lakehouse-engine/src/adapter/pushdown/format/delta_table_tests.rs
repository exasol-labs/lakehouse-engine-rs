use delta_kernel::schema::DataType as DeltaType;
use object_store::PutPayload;
use object_store::memory::InMemory;

use super::*;
use crate::adapter::pushdown::test_support::{nullable_field, sample_storage, user_message};

fn physically_named(name: &str, physical_name: &str) -> StructField {
    StructField::nullable(name, DeltaType::LONG).with_metadata([(
        "delta.columnMapping.physicalName",
        MetadataValue::String(physical_name.to_string()),
    )])
}

/// Scenario: A filter column resolves through its declared binding key
#[test]
fn a_declared_field_binds_to_the_snapshot_field_holding_its_physical_name() {
    let rename_swapped = StructType::try_new([
        physically_named("value", "col-id"),
        physically_named("id", "col-value"),
    ])
    .expect("distinct names");
    let declared = |physical_name: &str| LogicalField {
        physical_name: Some(physical_name.to_string()),
        ..nullable_field("id", "int64")
    };

    assert_eq!(
        snapshot_field(&rename_swapped, &declared("col-id")).map(|field| field.name().as_str()),
        Some("value"),
        "`id` declares `col-id`, which the current schema names `value`"
    );
    assert!(
        snapshot_field(&rename_swapped, &declared("col-dropped")).is_none(),
        "a key the snapshot lacks binds no field"
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_catalog_managed_log_without_catalog_commits_is_refused_not_failed() {
    use object_store::ObjectStoreExt;
    let plain = include_str!(
        "../../../../../../scripts/unity/fixtures/basic_partitioned/_delta_log/00000000000000000000.json"
    );
    for feature in ["catalogManaged", "catalogOwned-preview"] {
        // The kernel accepts a catalog-managed protocol only with in-commit timestamps enabled.
        let managed = plain
            .replace(
                r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
                &format!(
                    r#"{{"protocol":{{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["{feature}"],"writerFeatures":["{feature}","inCommitTimestamp"]}}}}"#
                ),
            )
            .replace(
                r#""configuration":{}"#,
                r#""configuration":{"delta.enableInCommitTimestamps":"true"}"#,
            );
        assert!(
            managed.contains(feature),
            "the fixture's protocol line was replaced"
        );
        let store = Arc::new(InMemory::new());
        let log = "t/_delta_log/00000000000000000000.json".into();
        store.put(&log, PutPayload::from(managed)).await.unwrap();

        let ident = CatalogTableIdent {
            namespace: vec!["ns".into()],
            name: "gt".into(),
        };
        let (root, storage) = ("s3://bucket/t/", sample_storage());
        let declared = declare_from_storage(root, &storage, store.clone(), ident)
            .await
            .unwrap();
        let queried = DeltaTable::open(root, storage, store, None).await;
        for reason in [
            declared.expect_err(feature),
            user_message(queried.err().expect(feature)),
        ] {
            assert!(
                reason.contains("catalog-managed") && reason.contains("no ratified version"),
                "{feature}: {reason}"
            );
        }
    }
}
