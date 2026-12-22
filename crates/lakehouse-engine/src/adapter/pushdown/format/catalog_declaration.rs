use arrow::datatypes::DataType as ArrowType;
use delta_kernel::schema::{StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use lakehouse_catalog::{CatalogColumn, CatalogTable, ColumnSourceType, TableFormat};

use super::delta_schema::classify_spark_column;
use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::tables::catalog_identifier_string;
use crate::scan::spec::LogicalField;
use crate::types::hive_type::parse_hive_type;
use crate::types::mapping::{arrow_type_to_tag, parse_spark_field};

/// The table property carrying a Delta table's column-mapping mode (PROTOCOL.md § Column Mapping).
pub(super) const COLUMN_MAPPING_MODE_PROPERTY: &str = "delta.columnMapping.mode";

/// The Delta, Unity Parquet, and Glue Parquet arm of [`super::declare_columns`], one entry
/// per column in catalog order. Unusable metadata refuses columns, never the statement.
pub(super) fn declare(table: &CatalogTable) -> Vec<ColumnDeclaration> {
    let (label, mode) = match (&table.format, table.columns.first().map(|c| &c.source_type)) {
        (TableFormat::Parquet, Some(ColumnSourceType::Spark { .. })) => ("Unity Parquet", None),
        (TableFormat::Parquet, Some(ColumnSourceType::Glue { .. })) => ("Glue", None),
        (TableFormat::Delta, Some(ColumnSourceType::Spark { .. })) => {
            ("Delta", table.properties.get(COLUMN_MAPPING_MODE_PROPERTY))
        }
        _ => return Vec::new(),
    };
    table
        .columns
        .iter()
        .zip(classify_columns(table, label, mode))
        .map(|(column, classified)| {
            let (source_type, refused) = match classified {
                Ok(field) => (field, None),
                Err(reason) => (refused_placeholder(&column.name), Some(reason)),
            };
            ColumnDeclaration {
                source_type,
                partition: table
                    .partition_columns
                    .iter()
                    .position(|name| *name == column.name),
                refused,
            }
        })
        .collect()
}

/// A refused column maps to no type, so its field only names it.
fn refused_placeholder(name: &str) -> LogicalField {
    LogicalField {
        field_id: None,
        name: name.to_string(),
        arrow_type: arrow_type_to_tag(&ArrowType::Utf8),
        nullable: true,
        initial_default: None,
        nested: None,
        physical_name: None,
    }
}

/// One entry per column in catalog order, `Err` with the refusal of a column that maps to no field.
/// `mode` is the catalog's copy of the column-mapping property, absent for a Parquet table.
fn classify_columns(
    table: &CatalogTable,
    label: &str,
    mode: Option<&String>,
) -> Vec<Result<LogicalField, String>> {
    let every_column_refused = |problem: String| {
        let refusal = |column: &CatalogColumn| {
            Err(format!(
                "{label} column '{}' cannot be declared: {problem}",
                column.name
            ))
        };
        table.columns.iter().map(refusal).collect()
    };
    let table_name = catalog_identifier_string(&table.ident);
    let mode = match mode.map(|raw| (raw, raw.parse::<ColumnMappingMode>())) {
        None => ColumnMappingMode::None,
        Some((_, Ok(mode))) => mode,
        Some((raw, Err(_))) => {
            return every_column_refused(format!(
                "table {table_name} sets {COLUMN_MAPPING_MODE_PROPERTY} to '{raw}', which is none \
                 of 'none', 'id', and 'name'"
            ));
        }
    };
    let fields: Vec<Result<StructField, String>> = table
        .columns
        .iter()
        .map(|column| {
            spark_field(column, &table.format)
                .map_err(|reason| format!("{label} column '{}': {reason}", column.name))
        })
        .collect();
    if let Err(error) = StructType::try_new(fields.iter().flatten().cloned()) {
        return every_column_refused(format!(
            "the columns of table {table_name} do not form one Spark schema: {error}"
        ));
    }
    fields
        .into_iter()
        .map(|field| classify_spark_column(&field?, mode, label))
        .collect()
}

/// A Delta column's nullability is its `type_json`'s; a Parquet column is forced nullable, because
/// a file missing the column reads NULL, which a required declaration would fail.
fn spark_field(column: &CatalogColumn, format: &TableFormat) -> Result<StructField, String> {
    match &column.source_type {
        ColumnSourceType::Spark { type_json } => {
            parse_spark_field(type_json.as_deref()).map(|field| StructField {
                name: column.name.clone(),
                nullable: field.nullable || *format == TableFormat::Parquet,
                ..field
            })
        }
        ColumnSourceType::Glue { hive_type } => parse_hive_type(hive_type)
            .map(|data_type| StructField::nullable(column.name.clone(), data_type)),
        ColumnSourceType::Iceberg(_) | ColumnSourceType::Parquet(_) => {
            Err("its catalog declares no Spark or Hive type for it".to_string())
        }
    }
}
