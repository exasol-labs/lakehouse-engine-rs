//! A virtual table that a pushdown request reads, with its identifier note and every column note
//! read once, when the request model is built. It composes `table_identity` and `column_notes`
//! and owns no note format.

use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::TableIdentifier;
use vs_expression::InvolvedTable;

use crate::adapter::column_notes::{ColumnDeclaration, DeclaredSchema};
use crate::adapter::table_identity::read_identifier;
use crate::types::exasol_type::ExasolType;

/// A virtual table that the pushed query reads.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VirtualTable {
    /// In Exasol, as `involvedTables` sends it.
    pub name: String,
    /// In the catalog, from the identifier note.
    pub source: TableIdentifier,
    pub columns: Vec<VirtualColumn>,
}

/// One column of a [`VirtualTable`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VirtualColumn {
    /// In Exasol, as `involvedTables` sends it.
    pub name: String,
    pub exa_type: ExasolType,
    /// The column note.
    pub source: ColumnDeclaration,
}

impl VirtualTable {
    /// Fails on the first unreadable note, and on a declaration the scan cannot plan from.
    pub(crate) fn read(table: InvolvedTable) -> Result<Self, UdfError> {
        let source = read_identifier(&table)?;
        let columns = table
            .columns
            .into_iter()
            .map(|column| {
                let source = ColumnDeclaration::read(
                    &table.name,
                    &column.name,
                    column.adapter_notes.as_deref(),
                )?;
                Ok(VirtualColumn {
                    name: column.name,
                    exa_type: column.data_type,
                    source,
                })
            })
            .collect::<Result<Vec<_>, UdfError>>()?;
        let read = Self {
            name: table.name,
            source,
            columns,
        };
        DeclaredSchema::checked(&read.name, read.columns.iter().map(|column| &column.source))?;
        Ok(read)
    }

    /// What a table reference prunes with.
    pub(crate) fn declared_schema(&self) -> DeclaredSchema {
        DeclaredSchema::of(&self.name, self.columns.iter().map(|column| &column.source))
    }

    /// Every column by its source name, the readable ones first: lower-casing the upper-cased
    /// name Exasol holds does not always give it back.
    pub(crate) fn source_column_names(&self) -> Vec<String> {
        let declared = self.declared_schema();
        let readable = declared.logical_schema.into_iter().map(|field| field.name);
        let refused = declared.refused_columns.into_iter();
        readable
            .chain(refused.map(|column| column.column_name))
            .collect()
    }

    /// The column a request names by `upper_name`, its upper-cased Exasol name.
    pub(crate) fn column(&self, upper_name: &str) -> Option<&VirtualColumn> {
        self.columns
            .iter()
            .find(|column| column.name.to_uppercase() == upper_name)
    }
}

#[cfg(test)]
#[path = "virtual_table_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "virtual_table_test_support_tests.rs"]
pub(crate) mod test_support;
