use crate::scan::test_support::logical_field;
use std::collections::BTreeMap;

use super::*;
use crate::adapter::pushdown::test_support::{
    SENTINEL_ACCESS_KEY, SENTINEL_SECRET_KEY, UNREACHABLE_CATALOG, catalog_table,
    closed_port_storage, connection_storage, sample_storage, unauthenticated_creds, user_message,
};
use crate::scan::spec::LogicalField;
use lakehouse_catalog::{CatalogTableIdent, ConnectionCreds, TableFormat};

#[test]
fn only_a_catalog_managed_feature_key_marks_a_table_catalog_managed() {
    let cases = [
        ("delta.feature.catalogManaged", true),
        ("delta.feature.catalogOwned-preview", true),
        ("delta.feature.deletionVectors", false),
        ("delta.columnMapping.mode", false),
    ];
    for (key, expected) in cases {
        let properties = BTreeMap::from([(key.to_string(), "supported".to_string())]);
        assert_eq!(is_catalog_managed(&properties), expected, "{key}");
    }
}

fn field(name: &str) -> LogicalField {
    logical_field(None, name, "int64", true)
}

/// Scenario: A Unity Catalog table answers from its table properties
#[test]
fn property_counts_answer_each_column_named_by_a_distinct_count_property() {
    let properties: BTreeMap<String, String> = [
        ("spark.sql.statistics.colStats.k.distinctCount", "12"),
        ("spark.sql.statistics.colStats.k.nullCount", "0"),
        ("spark.sql.statistics.colStats.a.b.distinctCount", "3"),
        ("spark.sql.statistics.colStats.neg.distinctCount", "-1"),
        ("spark.sql.statistics.colStats.text.distinctCount", "many"),
        ("delta.columnMapping.mode", "name"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    let columns = ["k", "a.b", "neg", "text", "K", "absent"].map(field);
    let asked: Vec<&LogicalField> = columns.iter().collect();
    assert_eq!(
        PropertyDistinctCounts::of(&properties).answer(&asked),
        vec![Some(12), Some(3), None, None, None, None]
    );
}

const TABLE_NAME: &str = "cat.sch.orders";

const STATIC_SECRET: &str = "minioadmin";

fn creds(use_vended_credentials: bool) -> ConnectionCreds {
    ConnectionCreds {
        use_vended_credentials,
        ..unauthenticated_creds()
    }
}

fn delta_table(
    storage_location: Option<&str>,
    vended_credential_key: Option<&str>,
) -> CatalogTable {
    CatalogTable {
        ident: CatalogTableIdent {
            namespace: vec!["cat".into(), "sch".into()],
            name: "orders".into(),
        },
        storage_location: storage_location.map(str::to_string),
        vended_credential_key: vended_credential_key.map(str::to_string),
        ..catalog_table(TableFormat::Delta, "")
    }
}

async fn refusal(table: &CatalogTable, use_vended_credentials: bool) -> String {
    refusal_as(table, &creds(use_vended_credentials), &sample_storage()).await
}

/// Why the Delta table `table` does not open for `creds`, whose static storage is `storage`.
async fn refusal_as(
    table: &CatalogTable,
    creds: &ConnectionCreds,
    storage: &StorageBackend,
) -> String {
    let session = UnityCatalogSession::new(UNREACHABLE_CATALOG, creds.clone());
    let unity = UnityTableStorage::new(&session, table, connection_storage(storage, creds));
    let opened = unity.open_delta().await;
    user_message(opened.err().expect("the table must not open"))
}

/// A role CONNECTION that vends takes the same vended path as a static one; its
/// session is only the effective static credential, so a missing vending key must
/// refuse rather than fall back to it either.
/// Scenario: Delta planning resolves its storage credential through the table's own catalog
#[tokio::test]
async fn vending_without_a_vending_key_errors_and_never_falls_back_to_static() {
    const SESSION_SECRET: &str = "SESSION_SECRET_SENTINEL";
    const SESSION_TOKEN: &str = "SESSION_TOKEN_SENTINEL";
    let role = ConnectionCreds {
        access_key: "ASIASESSIONKEYSENTINEL".into(),
        secret_key: SESSION_SECRET.into(),
        session_token: Some(SESSION_TOKEN.into()),
        aws_assume_role_arn: Some("arn:aws:iam::123456789012:role/lakehouse-reader".into()),
        ..creds(true)
    };
    let role_storage = crate::adapter::connection::storage_block(&role, true);

    for absent_key in [None, Some("")] {
        let table = delta_table(Some("s3://bucket/cat/sch/orders"), absent_key);
        let role_message = refusal_as(&table, &role, &role_storage).await;
        let message = refusal(&table, true).await;
        assert_eq!(
            role_message, message,
            "a role must leave the vended path's refusal unchanged"
        );
        for secret in [SESSION_SECRET, SESSION_TOKEN] {
            assert!(!role_message.contains(secret), "{role_message}");
        }

        assert!(
            message.contains(TABLE_NAME),
            "the refusal must name the table whose vending key is missing: {message}"
        );
        assert!(
            message.contains("vend"),
            "the refusal must state that no vending key was reported: {message}"
        );
        assert!(
            !message.contains("Delta version") && !message.contains("_delta_log"),
            "reaching the transaction log proves the static credential was used as a \
             fallback: {message}"
        );
        assert!(
            !message.contains(STATIC_SECRET),
            "no error may carry a credential value: {message}"
        );
    }
}

/// Scenario: An empty table storage location is rejected before any object-store access
#[tokio::test]
async fn empty_storage_location_errors_identically_under_both_credential_modes() {
    let mut messages = Vec::new();
    for location in [None, Some(""), Some("   ")] {
        for vending_key in [None, Some("table-id-1")] {
            for use_vended_credentials in [false, true] {
                messages.push(
                    refusal(&delta_table(location, vending_key), use_vended_credentials).await,
                );
            }
        }
    }

    let expected = &messages[0];
    assert!(
        messages.iter().all(|message| message == expected),
        "an empty storage location must report one text for every credential mode and \
         vending key: {messages:?}"
    );
    assert!(
        expected.contains(TABLE_NAME),
        "the refusal must name the table whose location is empty: {expected}"
    );
    assert!(
        expected.contains("EMPTY storage location"),
        "the refusal must name the empty storage location it rejected: {expected}"
    );
    assert!(
        !expected.contains(UNREACHABLE_CATALOG) && !expected.contains("minio:9000"),
        "no CONNECTION-derived address may stand in for the table's own location: \
         {expected}"
    );
}

const DELTA_TABLE_ROOT: &str = "s3://bucket/cat/sch/orders";

#[tokio::test]
async fn a_failed_log_read_reports_no_static_credential_value() {
    let table = delta_table(Some(DELTA_TABLE_ROOT), None);

    let message = refusal_as(&table, &creds(false), &closed_port_storage()).await;

    assert!(
        message.contains(DELTA_TABLE_ROOT),
        "the refusal must name the table root whose log could not be read: {message}"
    );
    assert!(
        !message.contains(SENTINEL_ACCESS_KEY),
        "no error may carry the access key it read through: {message}"
    );
    assert!(
        !message.contains(SENTINEL_SECRET_KEY),
        "no error may carry the secret key it read through: {message}"
    );
}
