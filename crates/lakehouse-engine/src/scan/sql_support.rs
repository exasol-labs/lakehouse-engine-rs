use arrow::datatypes::DataType;
use datafusion::common::DFSchema;

pub(super) use crate::exasol::quote_ident;
use crate::scan::spec::{ColumnRef, ProjectionItem};
use crate::types::mapping::{
    arrow_to_exasol_type, needs_json_fallback, needs_nested_json_rendering,
};

use super::binary_hex::{BINARY_HEX_UDF_NAME, raw_bytes_alias};
use super::binary_text::BINARY_TEXT_UDF_NAME;
use super::raw_scan::NESTED_JSON_RENDER_UDF_NAME;

/// Uppercase aliases let identifiers resolved in uppercase match any Parquet field casing.
/// A binary column is aliased to its hex text, so every expression over it sees what Exasol
/// sees, and its raw bytes get a second alias for the comparisons the adapter translates. Under
/// `binary_as_string` a variable-length one is aliased to its validated UTF-8 text instead.
/// Public so `tests/it/scan_agg_projection_pruning.rs` builds the same inner SELECT as production.
pub fn build_alias_items(schema: &DFSchema, binary_as_string: bool) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|f| {
            let column = quote_ident(f.name());
            let alias = f.name().to_uppercase();
            let label = alias.replace('\'', "''");
            match f.data_type() {
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                    if binary_as_string =>
                {
                    format!(
                        "{BINARY_TEXT_UDF_NAME}({column}, '{label}') AS {}",
                        quote_ident(&alias)
                    )
                }
                binary if binary.is_binary() => format!(
                    "{BINARY_HEX_UDF_NAME}({column}, '{label}') AS {}, {column} AS {}",
                    quote_ident(&alias),
                    quote_ident(&raw_bytes_alias(&alias))
                ),
                _ => format!("{column} AS {}", quote_ident(&alias)),
            }
        })
        .collect()
}

/// All columns are aliased, since the filter may reference an unprojected one.
pub(super) fn aliased_select(
    table_name: &str,
    schema: &DFSchema,
    binary_as_string: bool,
) -> String {
    format!(
        "SELECT {} FROM {table_name}",
        build_alias_items(schema, binary_as_string).join(", ")
    )
}

pub(super) fn append_where(sql: &mut String, filter: Option<&str>) {
    if let Some(filter) = filter
        && !filter.is_empty()
    {
        sql.push_str(" WHERE ");
        sql.push_str(filter);
    }
}

/// An expression or a repeated item gets a unique positional alias: a bare column and a CAST of
/// it derive equal names, which DataFusion rejects as duplicates (#136, #178). A
/// relation-qualified column is named `<alias>_<column>`, so two same-named columns of a join
/// stay distinct. Emission is positional.
pub(super) fn render_projection<'a>(
    items: &[ProjectionItem],
    column_type: impl Fn(&ColumnRef) -> Option<&'a DataType>,
) -> String {
    items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            let rendered = match item {
                ProjectionItem::Expr { expr } => expr.clone(),
                ProjectionItem::Column(column) => render_column(column, column_type(column)),
            };
            let alias = ProjectionItem::positional_alias(items, i).or_else(|| match item {
                ProjectionItem::Column(column) if column.relation.is_some() => {
                    Some(column.output_name())
                }
                _ => None,
            });
            match alias {
                Some(alias) => format!("{rendered} AS {}", quote_ident(&alias)),
                None => rendered,
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Nested columns call [`NESTED_JSON_RENDER_UDF_NAME`]; other incompatible columns get
/// `CAST(col AS VARCHAR)` so they arrive as Utf8. A binary alias already holds its hex text.
pub(super) fn render_column(column: &ColumnRef, data_type: Option<&DataType>) -> String {
    let name = quote_ident(&column.name.to_uppercase());
    let ident = match &column.relation {
        Some(relation) => format!("{}.{name}", quote_ident(relation)),
        None => name,
    };
    match data_type {
        Some(dt) if dt.is_binary() => ident,
        Some(dt) if needs_nested_json_rendering(dt) => {
            format!("{NESTED_JSON_RENDER_UDF_NAME}({ident})")
        }
        Some(dt) if needs_json_fallback(dt) => format!("CAST({ident} AS VARCHAR)"),
        _ => ident,
    }
}

/// A sort key of a per-shard top-N, ranked by the value the shard emits, since that is what the
/// Exasol-side wrapper merges and ranks; ranking anything else can cut a row the wrapper's global
/// top-`n` needs. Exasol's VARCHAR has no empty string (`''` arrives as NULL), and `emit_batch`
/// emits `NaN` as NULL (#246).
pub(super) fn render_sort_target(column: &ColumnRef, data_type: Option<&DataType>) -> String {
    let emitted = render_column(column, data_type);
    match data_type {
        Some(DataType::Float32 | DataType::Float64) => {
            format!("CASE WHEN isnan({emitted}) THEN NULL ELSE {emitted} END")
        }
        Some(dt) if arrow_to_exasol_type(dt).is_character() => {
            format!("nullif({emitted}, '')")
        }
        _ => emitted,
    }
}

#[cfg(test)]
#[path = "sql_support_tests.rs"]
mod tests;
