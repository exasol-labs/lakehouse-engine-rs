//! The OPA fixture: four tables of one row shape in namespace `opa` of the `lakehouse_authz`
//! warehouse, and the virtual schema over them that checks no permission.
//! `lakekeeper_authz` owns their grants, so one reconciliation covers the whole warehouse.
#![cfg(feature = "lakekeeper-e2e")]

use std::sync::{Arc, OnceLock};

use anyhow::Result;
use arrow::array::{Decimal128Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use serde_json::{Value, json};

use super::e2e_harness::{VsProps, create_virtual_schema_with_password, exa_conn};
use super::lakekeeper::{
    LAKEKEEPER_CATALOG_URI_INTERNAL, WAREHOUSE_AUTHZ, lakekeeper_connection_password,
};
use super::seed::{SeedCatalogAuth, build_seed_catalog_with_auth, create_and_append};

pub const OPA_NAMESPACE: &str = "opa";
pub const OPA_ALLOWED: &str = "allowed";
pub const OPA_DENIED: &str = "denied";
pub const OPA_DENIED_COLUMN: &str = "denied_column";
/// The policy names this table and its column `Secret` in lower case.
pub const OPA_DENIED_MIXED: &str = "Denied_Mixed";
pub const OPA_TABLES: [&str; 4] = [OPA_ALLOWED, OPA_DENIED, OPA_DENIED_COLUMN, OPA_DENIED_MIXED];

pub const VS_OPA: &str = "LK_OPA_LAKEHOUSE";
pub const CONN_OPA: &str = "LK_OPA_CATALOG_CREDS";

/// The decision of `scripts/opa/lakehouse/policy.rego`, as the adapter reaches it.
pub const OPA_POLICY_URI_INTERNAL: &str = "http://opa:8181/v1/data/lakehouse/allow";
/// The decision that Trino uses: the bridge with `scripts/opa/lakehouse/allow_managed.rego`.
pub const OPA_BRIDGE_POLICY_URI_INTERNAL: &str = "http://opa:8181/v1/data/trino/allow";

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
        create_and_append(
            &catalog,
            OPA_NAMESPACE,
            table,
            opa_schema(table)?,
            [opa_batch(table)?],
        )
        .await?;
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
                .with_field("opa_trino_catalog", "unused"),
        );
    });
}
