use std::collections::BTreeSet;

use exasol_udf_sdk::error::UdfError;
use vs_expression::Expr;

use super::ResolvedScan;
use super::binary_filter::with_binary_literals;
use super::context::PushdownContext;
use super::support::{ColumnTypes, InvolvedColumns};
use crate::adapter::permission::PermissionCheck;
use crate::adapter::statement_state::StatementCatalog;
use crate::scan::spec::LogicalField;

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
    /// `tables` pairs each identifier with the table's columns as the request declares them. Every
    /// identifier passes its kind's rule before any catalog request, so a malformed one surfaces
    /// its own error instead of a transport error.
    ///
    /// With an enforced `permission`, one check covers the tables that no earlier request of the
    /// statement checked, before any of them is loaded.
    pub(super) async fn for_request(
        statement: &'a StatementCatalog,
        permission: &'a PermissionCheck,
        tables: &[(&str, &InvolvedColumns<'_>)],
        context: &'a PushdownContext<'a>,
    ) -> Result<Self, UdfError> {
        let client = statement.client();
        let identifiers: Vec<&str> = tables.iter().map(|(identifier, _)| *identifier).collect();
        for identifier in &identifiers {
            client.check_identifier(identifier)?;
        }
        if let PermissionCheck::Enforced(gate) = permission {
            let new = statement.unchecked(&identifiers);
            let unchecked: Vec<_> = tables
                .iter()
                .filter(|(identifier, _)| new.contains(identifier))
                .map(|(identifier, involved)| (*identifier, &involved.notes))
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
