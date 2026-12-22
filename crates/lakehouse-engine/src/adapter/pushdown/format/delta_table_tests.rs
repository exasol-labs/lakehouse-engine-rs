use delta_kernel::schema::DataType as DeltaType;
use object_store::PutPayload;
use object_store::memory::InMemory;

use super::*;
use crate::adapter::pushdown::test_support::{
    delta_commit_zero_key, nullable_field, sample_storage, user_message,
};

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

const PLAIN_LOG: &str = include_str!(
    "../../../../../../scripts/unity/fixtures/basic_partitioned/_delta_log/00000000000000000000.json"
);
const PLAIN_PROTOCOL: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
const LOG_ROOT: &str = "s3://bucket/t/";

async fn store_with_log(log: String) -> Arc<InMemory> {
    use object_store::ObjectStoreExt;
    let store = Arc::new(InMemory::new());
    let path = delta_commit_zero_key("t").into();
    store.put(&path, PutPayload::from(log)).await.unwrap();
    store
}

async fn declared(store: Arc<InMemory>) -> Result<Result<CatalogTable, String>, UdfError> {
    let ident = CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: "gt".into(),
    };
    declare_from_storage(LOG_ROOT, &sample_storage(), store, ident).await
}

#[tokio::test]
async fn a_protocol_beyond_the_kernel_is_unsupported_and_an_unreadable_log_is_an_error() {
    for (protocol, named) in [
        (
            r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["futureFeature"],"writerFeatures":["futureFeature"]}}"#,
            "futureFeature",
        ),
        (
            r#"{"protocol":{"minReaderVersion":4,"minWriterVersion":2}}"#,
            "Unsupported minimum reader version 4",
        ),
    ] {
        let log = PLAIN_LOG.replace(PLAIN_PROTOCOL, protocol);
        assert!(log.contains(protocol), "the protocol line was replaced");
        let reason = declared(store_with_log(log).await)
            .await
            .expect("an unsupported table is no error")
            .expect_err(named);
        assert!(reason.contains(named), "{reason}");
    }

    let corrupt = store_with_log("not a Delta log".into()).await;
    for (store, case) in [(corrupt, "corrupt"), (Arc::new(InMemory::new()), "absent")] {
        assert!(declared(store).await.is_err(), "an {case} log is an error");
    }
}

#[tokio::test]
async fn a_catalog_managed_log_without_catalog_commits_is_unsupported() {
    for feature in ["catalogManaged", "catalogOwned-preview"] {
        // The kernel accepts a catalog-managed protocol only with in-commit timestamps enabled.
        let managed = PLAIN_LOG
            .replace(
                PLAIN_PROTOCOL,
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
        let store = store_with_log(managed).await;
        let declared = declared(Arc::clone(&store)).await.unwrap();
        let queried = DeltaTable::open(LOG_ROOT, sample_storage(), store, None).await;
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
