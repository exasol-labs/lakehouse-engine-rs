//! The OPA fixture: four tables of one row shape and the row-filtered table `filtered` in
//! namespace `opa` of the `lakehouse_authz` warehouse, the virtual schema over them that checks no
//! permission, and the row filters the stack's OPA serves for one probe user.
//! `lakekeeper_authz` owns their grants, so one reconciliation covers the whole warehouse.
#![cfg(any(feature = "lakekeeper-e2e", feature = "azure-e2e"))]

use std::sync::{Arc, OnceLock};

use anyhow::Result;
use arrow::array::{
    BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use serde_json::{Value, json};

use super::e2e_harness::{VsProps, create_virtual_schema_with_password, exa_conn};
use super::lakekeeper::{
    LAKEKEEPER_CATALOG_URI_INTERNAL, WAREHOUSE_AUTHZ, http_client, lakekeeper_connection_password,
    opa_port,
};
use super::seed::{SeedCatalogAuth, build_seed_catalog_with_auth, create_and_append};

pub const OPA_NAMESPACE: &str = "opa";
pub const OPA_ALLOWED: &str = "allowed";
pub const OPA_DENIED: &str = "denied";
pub const OPA_DENIED_COLUMN: &str = "denied_column";
/// The policy names this table and its column `Secret` in lower case.
pub const OPA_DENIED_MIXED: &str = "Denied_Mixed";
/// `scripts/opa/lakehouse/row_filters.rego` filters this table, and no other.
pub const OPA_FILTERED: &str = "filtered";
pub const OPA_TABLES: [&str; 5] = [
    OPA_ALLOWED,
    OPA_DENIED,
    OPA_DENIED_COLUMN,
    OPA_DENIED_MIXED,
    OPA_FILTERED,
];

pub const VS_OPA: &str = "LK_OPA_LAKEHOUSE";
pub const CONN_OPA: &str = "LK_OPA_CATALOG_CREDS";

/// The decision of `scripts/opa/lakehouse/policy.rego`, as the adapter reaches it.
pub const OPA_POLICY_URI_INTERNAL: &str = "http://opa:8181/v1/data/lakehouse/allow";
/// The row filters of `scripts/opa/lakehouse/row_filters.rego`, as the adapter reaches them.
pub const OPA_ROW_FILTERS_URI_INTERNAL: &str = "http://opa:8181/v1/data/lakehouse/rowFilters";
/// The decision that Trino uses: the bridge with `scripts/opa/lakehouse/allow_managed.rego`.
pub const OPA_BRIDGE_POLICY_URI_INTERNAL: &str = "http://opa:8181/v1/data/trino/allow";

/// The Trino user the stack's `user_mapping` gives the probe Exasol user `LK_OPA_PROBE`.
pub const OPA_PROBE_TRINO_USER: &str = "lk.opa_probe@lakehouse.test";

pub const OPA_COLUMNS: [&str; 4] = ["id", "name", "amount", "secret"];

/// Every table holds these rows, in Exasol's JSON: a NULL in each nullable column.
pub fn opa_rows() -> Vec<Vec<Value>> {
    vec![
        vec![json!("1"), json!("alpha"), json!("10.5"), json!("s-1")],
        vec![json!("2"), json!("beta"), json!("-3.25"), Value::Null],
        vec![json!("3"), Value::Null, json!("1000"), json!("s-3")],
        vec![json!("4"), json!("delta"), Value::Null, json!("s-4")],
    ]
}

fn filtered_schema() -> Result<IcebergSchema> {
    let optional =
        |id, name, primitive| NestedField::optional(id, name, Type::Primitive(primitive));
    Ok(IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            optional(2, "region", PrimitiveType::String).into(),
            optional(3, "score", PrimitiveType::Double).into(),
            optional(4, "active", PrimitiveType::Boolean).into(),
            optional(5, "secret", PrimitiveType::String).into(),
            optional(6, "joined", PrimitiveType::Date).into(),
            optional(7, "seen", PrimitiveType::Timestamp).into(),
            optional(8, "owner", PrimitiveType::String).into(),
        ])
        .build()?)
}

fn filtered_batch() -> Result<RecordBatch> {
    let schema = ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
        Field::new("active", DataType::Boolean, true),
        Field::new("secret", DataType::Utf8, true),
        Field::new("joined", DataType::Date32, true),
        Field::new(
            "seen",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("owner", DataType::Utf8, true),
    ]);
    Ok(RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
            Arc::new(StringArray::from(vec![
                Some("EU"),
                Some("EU"),
                Some("US"),
                None,
                Some("EU"),
                Some(""),
            ])),
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(2.5),
                Some(10.0),
                Some(-1.0),
                None,
                Some(3.0),
            ])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
                None,
                Some(true),
                Some(false),
            ])),
            Arc::new(StringArray::from(vec![
                Some("s-1"),
                None,
                Some("s-3"),
                Some("x"),
                Some("s-5"),
                Some("s-6"),
            ])),
            // 2024-01-31, 2024-02-29, 2023-12-31, NULL, 2024-03-01, 2024-01-01.
            Arc::new(Date32Array::from(vec![
                Some(19753),
                Some(19782),
                Some(19722),
                None,
                Some(19783),
                Some(19723),
            ])),
            // 2024-01-01 00:00:00, 2024-01-01 00:00:00.000001, 2023-12-31 23:30:00, NULL,
            // 2024-06-30 22:00:00, 2024-02-29 12:00:00.
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(1_704_067_200_000_000),
                Some(1_704_067_200_000_001),
                Some(1_704_065_400_000_000),
                None,
                Some(1_719_784_800_000_000),
                Some(1_709_208_000_000_000),
            ])),
            Arc::new(StringArray::from(vec![
                Some(OPA_PROBE_TRINO_USER),
                Some("LK.OPA_PROBE@lakehouse.test"),
                Some("bob@lakehouse.test"),
                None,
                Some(OPA_PROBE_TRINO_USER),
                Some(""),
            ])),
        ],
    )?)
}

fn secret_column(table: &str) -> &'static str {
    if table == OPA_DENIED_MIXED {
        "Secret"
    } else {
        "secret"
    }
}

fn opa_schema(table: &str) -> Result<IcebergSchema> {
    Ok(IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(
                3,
                "amount",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2,
                }),
            )
            .into(),
            NestedField::optional(
                4,
                secret_column(table),
                Type::Primitive(PrimitiveType::String),
            )
            .into(),
        ])
        .build()?)
}

fn opa_batch(table: &str) -> Result<RecordBatch> {
    let schema = ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("amount", DataType::Decimal128(10, 2), true),
        Field::new(secret_column(table), DataType::Utf8, true),
    ]);
    Ok(RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                Some("alpha"),
                Some("beta"),
                None,
                Some("delta"),
            ])),
            Arc::new(
                Decimal128Array::from(vec![Some(1050), Some(-325), Some(100_000), None])
                    .with_precision_and_scale(10, 2)?,
            ),
            Arc::new(StringArray::from(vec![
                Some("s-1"),
                None,
                Some("s-3"),
                Some("s-4"),
            ])),
        ],
    )?)
}

/// Idempotent through the shared seed path: a table that already holds its rows is kept.
pub async fn seed_opa_tables(catalog_url: &str, auth: SeedCatalogAuth) -> Result<()> {
    let catalog =
        build_seed_catalog_with_auth(catalog_url, WAREHOUSE_AUTHZ, "lakehouse-e2e-opa", auth)
            .await?;
    for table in OPA_TABLES {
        let (schema, batch) = match table {
            OPA_FILTERED => (filtered_schema()?, filtered_batch()?),
            _ => (opa_schema(table)?, opa_batch(table)?),
        };
        create_and_append(&catalog, OPA_NAMESPACE, table, schema, [batch]).await?;
    }
    Ok(())
}

/// The operator's CONNECTION with static storage keys and no permission check. Its OPA address is a
/// closed port and holds user information, so a request that contacts or validates it fails.
pub fn ensure_opa_virtual_schema() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        create_virtual_schema_with_password(
            &mut exa_conn(),
            &VsProps::new(VS_OPA, OPA_NAMESPACE).with_catalog_conn_name(CONN_OPA),
            LAKEKEEPER_CATALOG_URI_INTERNAL,
            &lakekeeper_connection_password(WAREHOUSE_AUTHZ, false)
                .with_field("opa_policy_uri", "http://user@127.0.0.1:1/allow")
                .with_field("opa_row_filters_uri", "http://user@127.0.0.1:1/rowFilters")
                .with_field("opa_trino_catalog", "unused"),
        );
    });
}

/// Sets the row filters that the stack's OPA answers for the probe user, as the JSON value of the
/// answer's `result`: a list of filters, or `null`.
pub fn set_probe_row_filters(result: Value) {
    let url = format!(
        "http://localhost:{}/v1/data/lakehouse_e2e/probe_filters",
        opa_port()
    );
    let response = http_client()
        .put(&url)
        .json(&result)
        .send()
        .unwrap_or_else(|e| panic!("PUT {url}: {e}"));
    assert!(
        response.status().is_success(),
        "PUT {url} answered {}",
        response.status()
    );
}
