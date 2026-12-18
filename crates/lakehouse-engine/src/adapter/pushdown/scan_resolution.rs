use std::collections::BTreeSet;

use exasol_udf_sdk::error::UdfError;
use vs_expression::Expr;

use super::ResolvedScan;
use super::binary_filter::with_binary_literals;
use super::context::PushdownContext;
use super::support::ColumnTypes;
use crate::adapter::statement_state::StatementCatalog;
use crate::adapter::virtual_table::VirtualTable;
use crate::scan::spec::LogicalField;

/// One request's tables, resolved through its statement's catalog, so every request of the
/// statement shares one catalog session and every reference to a table shares one load.
pub(super) struct TableScanResolver<'a> {
    statement: &'a StatementCatalog,
    context: &'a PushdownContext<'a>,
}

impl<'a> TableScanResolver<'a> {
    pub(super) fn new(statement: &'a StatementCatalog, context: &'a PushdownContext<'a>) -> Self {
        Self { statement, context }
    }

    /// Returns the table's per-column type map beside the scan.
    pub(super) async fn resolve(
        &self,
        table: &VirtualTable,
        filter: Option<&Expr>,
    ) -> Result<(ResolvedScan, ColumnTypes), UdfError> {
        let column_types = ColumnTypes::of(table, self.context.binary_as_string);
        // Retyped so every reader prunes binary comparisons on the raw bytes.
        let filter = filter.map(|filter| with_binary_literals(filter.clone(), &column_types));
        let loaded = self.statement.loaded_table(&table.source).await?;
        let scan = ResolvedScan::resolve(loaded.as_ref(), table.declared_schema(), filter.as_ref())
            .await?;
        Ok((scan, column_types))
    }

    /// The distinct count of each of `columns`, upper-cased request names of `table`. A refused
    /// or undeclared column has none, and the table is not asked when every column has none.
    pub(super) async fn distinct_counts(
        &self,
        table: &VirtualTable,
        columns: &BTreeSet<String>,
    ) -> Result<Vec<Option<u64>>, UdfError> {
        let fields: Vec<Option<&LogicalField>> = columns
            .iter()
            .map(|column| {
                table
                    .column(column)
                    .filter(|column| column.source.refused.is_none())
                    .map(|column| &column.source.source_type)
            })
            .collect();
        let asked: Vec<&LogicalField> = fields.iter().flatten().copied().collect();
        if asked.is_empty() {
            return Ok(vec![None; columns.len()]);
        }
        let loaded = self.statement.loaded_table(&table.source).await?;
        let mut answered = loaded.distinct_counts(&asked).await?.into_iter();
        Ok(fields
            .iter()
            .map(|field| field.and_then(|_| answered.next().flatten()))
            .collect())
    }
}
