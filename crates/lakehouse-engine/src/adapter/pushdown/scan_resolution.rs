use std::collections::BTreeSet;

use exasol_udf_sdk::error::UdfError;
use vs_expression::Expr;

use super::ResolvedScan;
use super::binary_filter::with_binary_literals;
use super::context::PushdownContext;
use super::support::{ColumnTypes, InvolvedColumns};
use crate::adapter::statement_state::StatementCatalog;
use crate::scan::spec::LogicalField;
use lakehouse_catalog::TableIdentifier;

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

    /// `table_identifier` is the original-cased identifier from the involved table's identifier
    /// note. `involved` is the table's columns as the request declares them; their raw column
    /// notes are parsed here once for every format before any table is loaded.
    ///
    /// Returns the table's per-column type map beside the scan, built here because only this
    /// point has both the request types and the binary layouts.
    pub(super) async fn resolve(
        &self,
        table: &TableIdentifier,
        filter: Option<&Expr>,
        involved: &InvolvedColumns<'_>,
    ) -> Result<(ResolvedScan, ColumnTypes), UdfError> {
        let declared = involved.notes.declared_schema()?;
        let column_types = ColumnTypes::of(
            involved,
            &declared.logical_schema,
            &declared.refused_columns,
            self.context.binary_as_string,
        );
        // Retyped so every reader prunes binary comparisons on the raw bytes.
        let filter = filter.map(|filter| with_binary_literals(filter.clone(), &column_types));
        let loaded = self.statement.loaded_table(table).await?;
        let scan = ResolvedScan::resolve(loaded.as_ref(), declared, filter.as_ref()).await?;
        Ok((scan, column_types))
    }

    /// The distinct count of each of `columns`, upper-cased request names of the table `scan`
    /// resolved. A name its declaration lacks has none, and no name asks the table nothing.
    pub(super) async fn distinct_counts(
        &self,
        table: &TableIdentifier,
        scan: &ResolvedScan,
        columns: &BTreeSet<String>,
    ) -> Result<Vec<Option<u64>>, UdfError> {
        let fields: Vec<Option<&LogicalField>> = columns
            .iter()
            .map(|column| {
                scan.logical_schema
                    .iter()
                    .find(|field| field.name.to_uppercase() == *column)
            })
            .collect();
        let asked: Vec<&LogicalField> = fields.iter().flatten().copied().collect();
        if asked.is_empty() {
            return Ok(vec![None; columns.len()]);
        }
        let loaded = self.statement.loaded_table(table).await?;
        let mut answered = loaded.distinct_counts(&asked).await?.into_iter();
        Ok(fields
            .iter()
            .map(|field| field.and_then(|_| answered.next().flatten()))
            .collect())
    }
}
