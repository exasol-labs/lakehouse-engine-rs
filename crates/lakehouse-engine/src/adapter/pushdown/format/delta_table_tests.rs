use crate::adapter::pushdown::test_support::connection_storage;
use crate::adapter::tests::parquet_fixture::in_memory_store;
use delta_kernel::schema::DataType as DeltaType;
use serde_json::Value as Json;

use super::super::ResolvedScan;
use super::*;
use crate::adapter::pushdown::test_support::{
    SENTINEL_ACCESS_KEY, SENTINEL_SECRET_KEY, UNREACHABLE_CATALOG, catalog_table,
    closed_port_storage, involved_notes, nullable_field, resolve_from_notes, sample_storage,
    user_message,
};
use lakehouse_catalog::{
    CatalogTable, CatalogTableIdent, ConnectionCreds, StorageBackend, TableFormat,
    UnityCatalogSession,
};

const TABLE_NAME: &str = "cat.sch.orders";

const STATIC_SECRET: &str = "minioadmin";

fn creds(use_vended_credentials: bool) -> ConnectionCreds {
    ConnectionCreds {
        warehouse: "123456789012".into(),
        endpoint: "http://minio:9000".into(),
        region: "us-east-1".into(),
        access_key: STATIC_SECRET.into(),
        secret_key: STATIC_SECRET.into(),
        session_token: None,
        path_style: Some(true),
        use_sigv4: true,
        use_vended_credentials,
        token: None,
        client_id: None,
        client_secret: None,
        oauth2_server_uri: None,
        scope: None,
        account_name: None,
        account_key: None,
        sas_token: None,
        ..Default::default()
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

/// The Delta table `table`, loaded and then pruned for `notes`.
async fn resolve_noted(
    table: &CatalogTable,
    notes: &[(String, String)],
    creds: &ConnectionCreds,
    storage: &StorageBackend,
    filter: Option<&Json>,
) -> Result<ResolvedScan, UdfError> {
    let session = UnityCatalogSession::new(UNREACHABLE_CATALOG, creds.clone());
    let connection = connection_storage(storage, creds);
    let load = DeltaTable::open(UnityTableStorage::new(&session, table, connection));
    resolve_from_notes(load, &involved_notes(TABLE_NAME, notes), filter).await
}

async fn refusal(table: &CatalogTable, use_vended_credentials: bool) -> String {
    refusal_as(table, &creds(use_vended_credentials), &sample_storage()).await
}

/// [`refusal`] for the effective credential set `creds`, whose static storage is `storage`.
async fn refusal_as(
    table: &CatalogTable,
    creds: &ConnectionCreds,
    storage: &StorageBackend,
) -> String {
    user_message(
        resolve_noted(table, &[], creds, storage, None)
            .await
            .expect_err("resolution must fail, never answer a scan"),
    )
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

/// Commit 0 of a name-mapped Delta table at `memory:///t/` whose double column `p`, stored as
/// `col-p`, partitions three `add` files at NaN, NULL, and 1.0.
fn nan_partitioned_snapshot() -> DeltaSnapshot {
    let field = |name: &str, id: i64, delta_type: &str| {
        serde_json::json!({"name": name, "type": delta_type, "nullable": true, "metadata": {
            "delta.columnMapping.id": id,
            "delta.columnMapping.physicalName": format!("col-{name}"),
        }})
    };
    let schema = serde_json::json!({"type": "struct", "fields": [
        field("id", 1, "long"),
        field("p", 2, "double"),
    ]});
    let add = |value: Option<&str>| {
        serde_json::json!({"add": {
            "path": format!("part-{}.parquet", value.unwrap_or("null")),
            "partitionValues": {"col-p": value},
            "size": 100,
            "modificationTime": 1,
            "dataChange": true,
        }})
    };
    let commit = [
        serde_json::json!({"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}}),
        serde_json::json!({"metaData": {
            "id": "t",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(),
            "partitionColumns": ["p"],
            "configuration": {
                "delta.columnMapping.mode": "name",
                "delta.columnMapping.maxColumnId": "2",
            },
            "createdTime": 1,
        }}),
        add(Some("NaN")),
        add(None),
        add(Some("1.0")),
    ]
    .map(|action| action.to_string())
    .join("\n");
    let store = futures::executor::block_on(in_memory_store(&[(
        "t/_delta_log/00000000000000000000.json",
        commit.as_bytes(),
    )]));
    DeltaSnapshot::open(store, "memory:///t/", None).unwrap_or_else(|_| panic!("the commit opens"))
}

/// Scenario: A null test on a float or double column also tests for NaN
#[test]
fn a_null_test_on_a_double_partition_column_prunes_by_partition_value() {
    use crate::adapter::pushdown::test_support::{ast, col, is_not_null, is_null};

    let mapped = |name: &str, arrow_type: &str| LogicalField {
        physical_name: Some(format!("col-{name}")),
        ..nullable_field(name, arrow_type)
    };
    let declared = DeclaredSchema {
        table: "T".into(),
        logical_schema: vec![mapped("id", "int64"), mapped("p", "float64")],
        partition_columns: vec!["p".into()],
        refused_columns: Vec::new(),
    };
    let snapshot = nan_partitioned_snapshot();
    let planned = |filter: &Json| -> Vec<String> {
        declared_files(&snapshot, &declared, Some(&ast(filter)))
            .expect("the files plan")
            .into_iter()
            .map(|file| file.path)
            .collect()
    };
    assert_eq!(
        planned(&is_null(col("P"))),
        ["part-NaN.parquet", "part-null.parquet"]
    );
    assert_eq!(planned(&is_not_null(col("P"))), ["part-1.0.parquet"]);
    assert_eq!(
        planned(&is_null(col("ID"))).len(),
        3,
        "a column that partitions nothing keeps every file"
    );
}
