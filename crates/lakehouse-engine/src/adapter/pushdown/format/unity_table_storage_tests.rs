use crate::scan::test_support::logical_field;
use std::collections::BTreeMap;

use super::super::ResolvedScan;
use super::*;
use crate::adapter::pushdown::test_support::{
    SENTINEL_ACCESS_KEY, SENTINEL_SECRET_KEY, UNREACHABLE_CATALOG, UNREADABLE_BODY,
    assert_mentions, catalog_table, closed_port_storage, compare, connection_storage,
    declared_notes, nullable_field, num_lit, or, predicate_equal, resolve_declared, sales_col,
    sales_equal, sample_storage, served_unreadable, unauthenticated_creds, unity_column,
    user_message,
};
use crate::adapter::tests::parquet_fixture::values;
use crate::scan::spec::LogicalField;
use crate::scan::test_support::column_binding_for;
use arrow::datatypes::{DataType as ArrowType, Field, Schema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use lakehouse_catalog::{CatalogTableIdent, ConnectionCreds, TableFormat};
use serde_json::{Value as Json, json};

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

const SALES_NAME: &str = "cat.sch.sales";

const SALES_PREFIX: &str = "unity/sales";

const SALES_ROOT: &str = "s3://bucket/unity/sales";

/// Each `(name, spark_type)` column is declared NOT NULL.
fn sales_table(columns: &[(&str, &str)], partition_columns: &[&str]) -> CatalogTable {
    let columns = columns
        .iter()
        .map(|(name, spark_type)| {
            let field =
                json!({"name": name, "type": spark_type, "nullable": false, "metadata": {}});
            unity_column(name, Some(field.to_string()))
        })
        .collect();
    CatalogTable {
        ident: CatalogTableIdent {
            namespace: vec!["cat".into(), "sch".into()],
            name: "sales".into(),
        },
        vended_credential_key: Some("table-sales".to_string()),
        partition_columns: partition_columns.iter().map(|c| c.to_string()).collect(),
        columns,
        ..catalog_table(TableFormat::Parquet, SALES_ROOT)
    }
}

fn id_table() -> CatalogTable {
    sales_table(&[("id", "long")], &[])
}

fn partitioned_table() -> CatalogTable {
    sales_table(
        &[("id", "long"), ("region", "string"), ("year", "integer")],
        &["year", "region"],
    )
}

fn under_table<'k>(keys: &'k [&str]) -> impl Iterator<Item = String> + 'k {
    keys.iter().map(|key| format!("{SALES_PREFIX}/{key}"))
}

async fn resolve_sales_with(
    table: &CatalogTable,
    storage: &StorageBackend,
    use_vended_credentials: bool,
    filter: Option<&Json>,
) -> Result<ResolvedScan, String> {
    let creds = ConnectionCreds {
        use_vended_credentials,
        ..unauthenticated_creds()
    };
    let session = UnityCatalogSession::new(UNREACHABLE_CATALOG, creds.clone());
    let connection = connection_storage(storage, &creds);
    let unity = UnityTableStorage::new(&session, table, connection);
    resolve_declared(unity.open_parquet(), SALES_NAME, table, filter)
        .await
        .map_err(user_message)
}

async fn resolve_sales(table: &CatalogTable, keys: &[&str]) -> ResolvedScan {
    resolve_sales_with(
        table,
        &served_unreadable(under_table(keys)).await.storage,
        false,
        None,
    )
    .await
    .expect("the Unity Parquet table resolves")
}

async fn sales_refusal(table: &CatalogTable, storage: StorageBackend, vended: bool) -> String {
    resolve_sales_with(table, &storage, vended, None)
        .await
        .expect_err("resolution must fail, never answer a scan")
}

/// Scenario: A Unity Parquet table lists its files through the shared directory seam and reads no footer
#[tokio::test]
async fn files_are_listed_through_the_seam_and_no_footer_is_read() {
    let under_table_keys = [
        "part-0.parquet",
        "a/b/part-2.parquet",
        "_SUCCESS",
        "part-4.snappy",
    ];
    let sibling = format!("{SALES_PREFIX}_archive/part-9.parquet");
    let storage = served_unreadable(under_table(&under_table_keys).chain([sibling]))
        .await
        .storage;

    let scan = resolve_sales_with(&id_table(), &storage, false, None)
        .await
        .expect("a listing over unreadable bodies resolves when no footer is read");

    assert_eq!(
        file_paths(&scan),
        vec!["a/b/part-2.parquet", "part-0.parquet"]
    );
    assert!(
        scan.files
            .iter()
            .all(|file| file.size == UNREADABLE_BODY.len() as u64)
    );
    assert_eq!(scan.table_root, SALES_ROOT);
    assert_eq!(scan.effective_storage, storage);
}

/// Scenario: A Unity Parquet column with no usable type descriptor is refused, and nullability always follows the file
#[tokio::test]
async fn declaration_refuses_a_column_without_a_usable_type_json_and_forces_nullable() {
    let mut table = sales_table(&[("id", "long"), ("payload", "binary")], &[]);
    let drifted =
        json!({"name": "customerid", "type": "string", "nullable": false, "metadata": {}});
    table.columns.extend([
        unity_column("CustomerId", Some(drifted.to_string())),
        unity_column("note", None),
        unity_column("broken", Some("{}".to_string())),
    ]);

    let scan = resolve_sales(&table, &["part-0.parquet"]).await;

    assert_eq!(
        scan.logical_schema,
        vec![
            nullable_field("id", "int64"),
            nullable_field("payload", "binary"),
            nullable_field("CustomerId", "utf8")
        ]
    );
    let refused: Vec<(&str, bool)> = scan
        .refused_columns
        .iter()
        .map(|refused| {
            let undescribed = refused.reason.contains("type_json");
            (refused.column_name.as_str(), undescribed)
        })
        .collect();
    assert_eq!(refused, vec![("note", true), ("broken", true)]);

    let unschematic = sales_table(&[("id", "long"), ("ID", "long")], &[]);
    let notes = declared_notes(&unschematic);
    let message = sales_refusal(&unschematic, sample_storage(), false).await;

    assert_eq!(notes.len(), 2, "CREATE still declares both columns");
    assert_mentions(
        &message,
        &[
            "virtual table 'cat.sch.sales' has no mappable column",
            "'id'",
            "'ID'",
            SALES_NAME,
            "do not form one Spark schema",
        ],
    );
}

#[tokio::test]
async fn file_columns_bind_under_the_case_fold_and_the_shared_cast_rules() {
    let table = sales_table(&[("CustomerId", "long"), ("amount", "integer")], &[]);
    let scan = resolve_sales(&table, &["part-0.parquet"]).await;
    let (logical, factory) = column_binding_for(&scan.logical_schema, &scan.table_root);
    let physical = Arc::new(Schema::new(vec![
        Field::new("region", ArrowType::Utf8, true),
        Field::new("customerid", ArrowType::Int32, true),
        Field::new("amount", ArrowType::Float64, true),
    ]));
    let adapter = factory
        .create(logical, physical)
        .expect("a refused column fails only a rewrite that references it");

    let widened = adapter
        .rewrite(Arc::new(Column::new("CustomerId", 0)))
        .expect("a drifted, narrower file column in the widening set binds");
    let bound = widened
        .downcast_ref::<CastExpr>()
        .and_then(|cast| cast.expr().downcast_ref::<Column>())
        .expect("the narrower int column is cast to the declared long");
    assert_eq!((bound.name(), bound.index()), ("customerid", 1));

    let message = adapter
        .rewrite(Arc::new(Column::new("amount", 1)) as Arc<dyn PhysicalExpr>)
        .expect_err("a double file column under an int declaration is refused")
        .to_string();
    assert_mentions(&message, &["'amount'", SALES_ROOT, "Float64", "Int32"]);
}

/// Scenario: Partition columns come from the catalog and partition values from the file paths
#[tokio::test]
async fn partition_columns_come_from_partition_index_and_values_from_paths() {
    let scan = resolve_sales(
        &partitioned_table(),
        &[
            "YEAR=2025/region=__HIVE_DEFAULT_PARTITION__/c.parquet",
            "d.parquet",
            "YEAR=2024/region=eu/a.parquet",
        ],
    )
    .await;

    assert_eq!(scan.partition_columns, vec!["year", "region"]);
    assert_eq!(
        scan.files
            .iter()
            .map(|file| file.partition_values.clone())
            .collect::<Vec<_>>(),
        vec![
            values(&[("year", Some("2024")), ("region", Some("eu"))]),
            values(&[("year", Some("2025")), ("region", None)]),
            values(&[("year", None), ("region", None)]),
        ]
    );
}

/// Scenario: A predicate on a partition column prunes files under the column's declared type
#[tokio::test]
async fn a_partition_predicate_prunes_under_the_declared_type() {
    let every_file = [
        "year=2024/region=eu/a.parquet",
        "year=2024/region=us/b.parquet",
        "year=2025/region=eu/c.parquet",
    ];
    let storage = served_unreadable(under_table(&every_file)).await.storage;
    let cases = [
        (
            sales_equal("REGION", "eu"),
            vec![every_file[0], every_file[2]],
        ),
        (
            predicate_equal(sales_col("YEAR"), num_lit("2024")),
            vec![every_file[0], every_file[1]],
        ),
        (
            or([
                sales_equal("REGION", "us"),
                compare("predicate_less", num_lit("10"), sales_col("AMOUNT")),
            ]),
            every_file.to_vec(),
        ),
    ];

    for (filter, expected) in cases {
        let scan = resolve_sales_with(&partitioned_table(), &storage, false, Some(&filter))
            .await
            .expect("a filtered request resolves");
        assert_eq!(file_paths(&scan), expected, "{filter}");
    }
}

#[tokio::test]
async fn storage_is_resolved_through_the_shared_unity_path() {
    let no_location = CatalogTable {
        storage_location: None,
        ..id_table()
    };
    let no_vending_key = CatalogTable {
        vended_credential_key: None,
        ..id_table()
    };

    let empty_static = sales_refusal(&no_location, sample_storage(), false).await;
    let empty_vended = sales_refusal(&no_location, sample_storage(), true).await;
    let no_key = sales_refusal(&no_vending_key, sample_storage(), true).await;
    let failed_listing = sales_refusal(&id_table(), closed_port_storage(), false).await;

    assert_eq!(empty_static, empty_vended);
    assert!(
        empty_static.contains(SALES_NAME) && empty_static.contains("EMPTY storage location"),
        "{empty_static}"
    );
    assert!(
        no_key.contains(SALES_NAME)
            && no_key.contains("vend")
            && !no_key.contains("failed to list"),
        "a listing proves a static-credential fallback: {no_key}"
    );
    assert!(
        failed_listing.contains("failed to list") && failed_listing.contains(SALES_PREFIX),
        "{failed_listing}"
    );
    for message in [&empty_static, &no_key, &failed_listing] {
        for secret in [STATIC_SECRET, SENTINEL_ACCESS_KEY, SENTINEL_SECRET_KEY] {
            assert!(!message.contains(secret), "{message}");
        }
    }
}

fn file_paths(scan: &ResolvedScan) -> Vec<&str> {
    scan.files.iter().map(|file| file.path.as_str()).collect()
}
