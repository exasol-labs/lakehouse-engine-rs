use crate::adapter::pushdown::test_support::{connection_storage, vendored_delta_store};
use delta_kernel::schema::DataType as DeltaType;
use object_store::memory::InMemory;
use object_store::{ObjectStore, PutPayload};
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

/// Scenario: A Delta table returns the rows of its current version
#[tokio::test]
async fn a_delta_table_outside_unity_opens_from_its_storage_alone() {
    let store = vendored_delta_store("basic_partitioned").await;

    let table = DeltaTable::open_in_storage("s3://bucket/t/", sample_storage(), store)
        .await
        .expect("the log opens without a catalog");

    let planned = table
        .prune(
            &DeclaredSchema {
                table: "T".into(),
                logical_schema: vec![
                    nullable_field("letter", "utf8"),
                    nullable_field("number", "int64"),
                ],
                partition_columns: vec!["letter".into()],
                refused_columns: Vec::new(),
            },
            None,
        )
        .await
        .expect("every active file is planned");
    assert_eq!(planned.table_root, "s3://bucket/t/");
    assert!(!planned.files.is_empty());
    let field = nullable_field("letter", "utf8");
    assert_eq!(table.distinct_counts(&[&field]).await.unwrap(), [None]);
}

#[tokio::test]
async fn a_location_without_a_delta_log_names_the_root_and_is_no_catalog_fallback() {
    let message = DeltaTable::open_in_storage(
        "s3://bucket/missing/",
        sample_storage(),
        Arc::new(InMemory::new()),
    )
    .await
    .err()
    .expect("no log, no table")
    .to_string();

    assert!(message.contains("s3://bucket/missing/"), "{message}");
}

fn generic_ident() -> CatalogTableIdent {
    CatalogTableIdent {
        namespace: vec!["ns".into()],
        name: "gt".into(),
    }
}

async fn declared_notes(fixture: &str) -> (CatalogTable, Vec<Json>) {
    let DeltaDeclaration::Declared(declared) = declare_from_storage(
        "s3://bucket/t/",
        &sample_storage(),
        vendored_delta_store(fixture).await,
        generic_ident(),
        Some("sales".into()),
    )
    .await
    .expect("the vendored log opens") else {
        panic!("the kernel reads the vendored log");
    };
    let notes = crate::adapter::pushdown::format::declare_columns(&declared)
        .into_iter()
        .map(|note| serde_json::from_str(&note.expect("every column is declared")).unwrap())
        .collect();
    (*declared, notes)
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_location_without_a_log_is_a_kernel_refusal_and_an_unreachable_store_an_error() {
    let refused = declare_from_storage(
        "s3://bucket/missing/",
        &sample_storage(),
        Arc::new(InMemory::new()),
        generic_ident(),
        None,
    )
    .await
    .expect("a missing log is the log's own state");
    let DeltaDeclaration::Refused(reason) = refused else {
        panic!("a location without a log is refused");
    };
    assert!(reason.contains("s3://bucket/missing/"), "{reason}");

    let storage = closed_port_storage();
    let store = crate::scan::build_table_root_store(
        &storage,
        DELTA_TABLE_ROOT,
        4,
        &storage.secret_values(),
    )
    .unwrap();
    let error = declare_from_storage(DELTA_TABLE_ROOT, &storage, store, generic_ident(), None)
        .await
        .err()
        .expect("a store that cannot be reached fails CREATE");
    let message = error.to_string();
    assert!(message.contains(DELTA_TABLE_ROOT), "{message}");
    assert!(!message.contains(SENTINEL_SECRET_KEY), "{message}");
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[tokio::test]
async fn a_delta_snapshot_declares_its_columns_partitions_and_comment() {
    let (declared, notes) = declared_notes("basic_partitioned").await;

    assert_eq!(declared.format, TableFormat::Delta);
    assert_eq!(declared.storage_location.as_deref(), Some("s3://bucket/t/"));
    assert_eq!(declared.comment.as_deref(), Some("sales"));
    assert_eq!(declared.partition_columns, ["letter"]);
    let names: Vec<&str> = declared.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["letter", "number", "a_float"]);
    let letter = &notes[0];
    assert_eq!(letter["partition"], 0, "{letter}");
    assert!(notes[1].get("partition").is_none(), "{}", notes[1]);
    assert!(declared.columns.iter().all(|c| c.comment.is_none()));
}

/// Scenario: Delta and Parquet generic tables are listed beside the Iceberg tables with columns read from their files
#[tokio::test]
async fn a_name_mapped_delta_snapshot_binds_each_column_to_its_physical_name() {
    let (_, notes) = declared_notes("cdf-column-mapping-name-mode").await;

    assert!(!notes.is_empty());
    for note in &notes {
        assert!(
            note["sourceType"]["physical_name"]
                .as_str()
                .is_some_and(|p| p.starts_with("col-")),
            "a name-mapped column must carry its physical name: {note}"
        );
    }
}

/// Answers `PermissionDenied` to every read of a checkpoint file, as a vended credential that
/// does not cover it would.
#[derive(Debug)]
struct CheckpointRefusingStore(Arc<dyn ObjectStore>);

impl std::fmt::Display for CheckpointRefusingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CheckpointRefusingStore({})", self.0)
    }
}

#[async_trait::async_trait]
impl ObjectStore for CheckpointRefusingStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if location.as_ref().contains(".checkpoint.") {
            return Err(object_store::Error::PermissionDenied {
                path: location.to_string(),
                source: "403 Forbidden".into(),
            });
        }
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.0.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_checkpoint_the_store_refuses_fails_the_declaration() {
    let store = Arc::new(CheckpointRefusingStore(
        vendored_delta_store("multi-part-stats").await,
    ));
    let declared = declare_from_storage(
        "s3://bucket/t/",
        &sample_storage(),
        store,
        generic_ident(),
        None,
    )
    .await;
    assert!(
        declared.is_err(),
        "a checkpoint the store refuses is a storage failure, not a refusal: {:?}",
        declared.map(|d| match d {
            DeltaDeclaration::Declared(_) => "declared".to_string(),
            DeltaDeclaration::Refused(reason) => reason,
        })
    );
}

/// The vendored `basic_partitioned` table whose first commit declares the reader feature
/// `feature`, as a catalog-managed table's log does.
async fn delta_store_declaring(feature: &str) -> Arc<dyn ObjectStore> {
    use object_store::ObjectStoreExt;
    let store = vendored_delta_store("basic_partitioned").await;
    let key = object_store::path::Path::from("t/_delta_log/00000000000000000000.json");
    let first = String::from_utf8(
        store
            .get(&key)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let gated = first.replace(
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        &format!(
            r#"{{"protocol":{{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["{feature}"],"writerFeatures":["{feature}","inCommitTimestamp"]}}}}"#
        ),
    );
    // The kernel accepts a catalog-managed protocol only with in-commit timestamps enabled.
    let gated = gated.replace(
        r#""configuration":{}"#,
        r#""configuration":{"delta.enableInCommitTimestamps":"true"}"#,
    );
    assert_ne!(gated, first, "the fixture's protocol line was replaced");
    store.put(&key, PutPayload::from(gated)).await.unwrap();
    store
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[tokio::test]
async fn a_catalog_managed_log_without_catalog_commits_is_refused_not_failed() {
    for feature in ["catalogManaged", "catalogOwned-preview"] {
        let declared = declare_from_storage(
            "s3://bucket/t/",
            &sample_storage(),
            delta_store_declaring(feature).await,
            generic_ident(),
            None,
        )
        .await;
        match declared {
            Ok(DeltaDeclaration::Refused(reason)) => assert!(
                !reason.contains("Unity Catalog"),
                "{feature}: the refusal must not name another catalog: {reason}"
            ),
            Ok(DeltaDeclaration::Declared(_)) => panic!("{feature}: declared"),
            Err(error) => panic!("{feature}: a catalog-managed log is a refusal: {error}"),
        }
    }
}
