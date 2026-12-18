//! A virtual table that a pushdown request reads, with its identifier note and every column note
//! read once, when the request model is built. It composes `table_identity` and `column_notes`
//! and owns no note format.

use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::TableIdentifier;
use vs_expression::{Column, Expr, FilterColumn, InvolvedTable, OperandKind};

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
    /// The `AND` of the OPA row filters the querying user reads it under, over the columns'
    /// upper-cased Exasol names. Every scan of the table applies it.
    pub row_filter: Option<Expr>,
}

impl VirtualColumn {
    fn operand_kind(&self) -> Option<OperandKind> {
        let field = &self.source.source_type;
        if self.source.refused.is_some() {
            return None;
        }
        match self.exa_type {
            ExasolType::Boolean => Some(OperandKind::Boolean),
            ExasolType::Decimal(_) | ExasolType::DoublePrecision => Some(OperandKind::Numeric),
            ExasolType::Char { .. } | ExasolType::Varchar { .. }
                if field.nested.is_none()
                    && matches!(field.arrow_type.as_str(), "utf8" | "large_utf8") =>
            {
                Some(OperandKind::String)
            }
            _ => None,
        }
    }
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
            row_filter: None,
        };
        read.declared_schema().ensure_scannable()?;
        Ok(read)
    }

    /// What a table reference prunes with.
    pub(crate) fn declared_schema(&self) -> DeclaredSchema {
        DeclaredSchema::of(&self.name, self.columns.iter().map(|column| &column.source))
    }

    /// The column a request names by `upper_name`, its upper-cased Exasol name.
    pub(crate) fn column(&self, upper_name: &str) -> Option<&VirtualColumn> {
        self.columns
            .iter()
            .find(|column| column.name.to_uppercase() == upper_name)
    }

    /// The columns a Trino row filter may name, by source name, as Trino names them. Only a
    /// readable numeric, text, or boolean column has a kind: binary and nested columns declare
    /// Exasol text but hold no Trino `varchar`.
    pub(crate) fn filter_columns(&self) -> Vec<FilterColumn> {
        self.columns
            .iter()
            .map(|column| FilterColumn {
                name: column.source.source_type.name.clone(),
                column: Column::new(column.name.to_uppercase()),
                kind: column.operand_kind(),
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "virtual_table_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "virtual_table_test_support_tests.rs"]
pub(crate) mod test_support;
