use std::collections::BTreeSet;

use exasol_udf_sdk::error::UdfError;
use vs_expression::Expr;

use super::binary_filter::with_binary_literals;
use super::context::PushdownContext;
use super::support::{ColumnTypes, InvolvedColumns, involved_columns};
use super::{AdapterRequest, ResolvedScan};
use crate::adapter::column_notes::TableNotes;
use crate::adapter::permission::PermissionCheck;
use crate::adapter::statement_state::StatementCatalog;
use crate::adapter::table_identity::read_identifier;
use crate::scan::spec::LogicalField;

#[cfg(test)]
#[path = "scan_resolution_tests.rs"]
mod tests;

/// Runs once per request, right after it is parsed and before it is planned. Every involved table's
/// identifier passes its kind's rule before any catalog request, so a malformed one surfaces its
/// own error instead of a transport error.
///
/// With an enforced `permission`, one check then covers the involved tables that no earlier request
/// of the statement checked. [`TableScanResolver::resolve`] refuses a table this did not admit.
pub(crate) async fn admit_tables(
    request: &AdapterRequest,
    statement: &StatementCatalog,
    permission: &PermissionCheck,
) -> Result<(), UdfError> {
    let tables = request
        .involved_tables()
        .iter()
        .map(|table| {
            let identifier = read_identifier(request, &table.name)?;
            Ok((identifier, involved_columns(Some(table)).notes))
        })
        .collect::<Result<Vec<_>, UdfError>>()?;
    let client = statement.client();
    for (identifier, _) in &tables {
        client.check_identifier(identifier)?;
    }
    let PermissionCheck::Enforced(gate) = permission else {
        return Ok(());
    };
    let identifiers: Vec<&str> = tables.iter().map(|(table, _)| table.as_str()).collect();
    let new = statement.unchecked(&identifiers);
    let unchecked: Vec<(&str, &TableNotes)> = tables
        .iter()
        .map(|(table, notes)| (table.as_str(), notes))
        .filter(|(table, _)| new.contains(table))
        .collect();
    if !unchecked.is_empty() {
        let creds = &statement.connection().creds;
        statement.admit(client.authorize(gate, &unchecked, creds).await?);
    }
    Ok(())
}

/// One request's tables, resolved through its statement's catalog, so every request of the
/// statement shares one catalog session and every reference to a table shares one load.
///
/// Every shape loads tables through [`Self::resolve`], which refuses a table that no permission
/// check admitted, so a shape added later cannot read an unchecked table.
pub(super) struct TableScanResolver<'a> {
    statement: &'a StatementCatalog,
    permission: &'a PermissionCheck,
    context: &'a PushdownContext<'a>,
}

impl<'a> TableScanResolver<'a> {
    pub(super) fn new(
        statement: &'a StatementCatalog,
        permission: &'a PermissionCheck,
        context: &'a PushdownContext<'a>,
    ) -> Self {
        Self {
            statement,
            permission,
            context,
        }
    }

    /// `table_identifier` is the original-cased identifier from the involved table's identifier
    /// note. `involved` is the table's columns as the request declares them; their raw column
    /// notes are parsed here once for every format before any table is loaded.
    ///
    /// Returns the table's per-column type map beside the scan, built here because only this
    /// point has both the request types and the binary layouts.
    pub(super) async fn resolve(
        &self,
        table_identifier: &str,
        filter: Option<&Expr>,
        involved: &InvolvedColumns<'_>,
    ) -> Result<(ResolvedScan, ColumnTypes), UdfError> {
        self.require_admitted(table_identifier)?;
        let declared = involved.notes.declared_schema()?;
        let column_types = ColumnTypes::of(
            involved,
            &declared.logical_schema,
            &declared.refused_columns,
            self.context.binary_as_string,
        );
        // Retyped so every reader prunes binary comparisons on the raw bytes.
        let filter = filter.map(|filter| with_binary_literals(filter.clone(), &column_types));
        let loaded = self.statement.loaded_table(table_identifier).await?;
        let scan = ResolvedScan::resolve(loaded.as_ref(), declared, filter.as_ref()).await?;
        Ok((scan, column_types))
    }

    /// The distinct count of each of `columns`, upper-cased request names of the table `scan`
    /// resolved. A name its declaration lacks has none, and no name asks the table nothing.
    pub(super) async fn distinct_counts(
        &self,
        table_identifier: &str,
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
        let loaded = self.statement.loaded_table(table_identifier).await?;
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
                "pushdown: the permission check did not cover table \
                 '{table_identifier}', so the adapter does not read it"
            ))),
        }
    }
}
