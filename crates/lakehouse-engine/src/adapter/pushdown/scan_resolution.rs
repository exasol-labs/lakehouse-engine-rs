use std::collections::BTreeSet;

use exasol_udf_sdk::error::UdfError;
use vs_expression::Expr;

use super::ResolvedScan;
use super::binary_filter::with_binary_literals;
use super::context::PushdownContext;
use super::support::{ColumnTypes, InvolvedColumns};
use crate::adapter::permission::PermissionCheck;
use crate::adapter::statement_state::StatementCatalog;
use crate::adapter::table_identity::TableIdentifier;
use crate::scan::spec::LogicalField;
use lakehouse_catalog::CheckedTable;

/// A generic note under another kind is never planned as an Iceberg table of the same name.
fn generic_note_outside_lakekeeper(table_identifier: &str) -> UdfError {
    UdfError::User(format!(
        "pushdown: table '{table_identifier}' is a Lakekeeper generic table, and the catalog kind \
         is no longer LAKEKEEPER; run ALTER VIRTUAL SCHEMA ... REFRESH to list the catalog's \
         tables under the current kind"
    ))
}

#[cfg(test)]
#[path = "scan_resolution_tests.rs"]
mod tests;

/// One request's tables, resolved through its statement's catalog, so every request of the
/// statement shares one catalog session and every reference to a table shares one load.
///
/// Every shape loads tables through [`Self::resolve`], so the permission check runs once here and
/// a shape added later cannot skip it.
pub(super) struct TableScanResolver<'a> {
    statement: &'a StatementCatalog,
    permission: &'a PermissionCheck,
    context: &'a PushdownContext<'a>,
}

impl<'a> TableScanResolver<'a> {
    /// Every `table_identifiers` entry passes its kind's identifier rule before any catalog
    /// request, so a malformed identifier surfaces its own error instead of a transport error.
    ///
    /// With an enforced `permission`, one batch-check covers the identifiers that no earlier
    /// request of the statement checked, before any of them is loaded.
    pub(super) async fn for_request(
        statement: &'a StatementCatalog,
        permission: &'a PermissionCheck,
        tables: &[&TableIdentifier],
        context: &'a PushdownContext<'a>,
    ) -> Result<Self, UdfError> {
        let client = statement.client();
        for table in tables {
            client.check_identifier(&table.name)?;
            if table.generic.is_some() && !client.reads_generic_tables() {
                return Err(generic_note_outside_lakekeeper(&table.name));
            }
        }
        if let PermissionCheck::Enforced(gate) = permission {
            let unchecked: Vec<CheckedTable<'_>> = statement
                .unchecked(tables)
                .into_iter()
                .map(TableIdentifier::checked)
                .collect();
            if !unchecked.is_empty() {
                let creds = &statement.connection().creds;
                statement.admit(client.authorize(gate, &unchecked, creds).await?);
            }
        }
        Ok(Self {
            statement,
            permission,
            context,
        })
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
        self.require_admitted(&table.name)?;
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

    fn require_admitted(&self, table_identifier: &str) -> Result<(), UdfError> {
        match self.permission {
            PermissionCheck::Off => Ok(()),
            PermissionCheck::Enforced(_) if self.statement.is_admitted(table_identifier) => Ok(()),
            PermissionCheck::Enforced(_) => Err(UdfError::User(format!(
                "pushdown: the Lakekeeper permission check did not cover table \
                 '{table_identifier}', so the adapter does not read it"
            ))),
        }
    }
}
