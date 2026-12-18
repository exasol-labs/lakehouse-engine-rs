//! Builds virtual tables and the identifier and column notes they are read from, as a pushdown
//! request carries them.

use serde_json::{Value as Json, json};

use super::{VirtualColumn, VirtualTable};
use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::pushdown::test_support::nullable_field;
use crate::adapter::table_identity::tests::iceberg_note;
use crate::scan::spec::LogicalField;
use crate::types::exasol_type::{ExasolType, exasol_type_to_json};
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{CatalogTableIdent, TableIdentifier};
use vs_expression::parse_request;

/// A virtual table under construction. Each column carries its own declaration, so no step
/// matches a declaration to a column by name.
#[derive(Debug, Clone)]
pub(crate) struct VirtualTableBuilder {
    name: String,
    identifier: String,
    columns: Vec<(String, ExasolType, ColumnDeclaration)>,
}

/// The virtual table `name`, whose catalog identifier is `lh.<name in lower case>`.
pub(crate) fn virtual_table(name: &str) -> VirtualTableBuilder {
    VirtualTableBuilder {
        name: name.to_string(),
        identifier: format!("lh.{}", name.to_lowercase()),
        columns: Vec::new(),
    }
}

/// The involved table `involved` as the request model reads it.
pub(crate) fn read_involved(involved: Json) -> Result<VirtualTable, UdfError> {
    let request = json!({
        "involvedTables": [involved],
        "pushdownRequest": {"selectListDataTypes": []},
    });
    let involved = parse_request(&request)?.involved_tables.remove(0);
    VirtualTable::read(involved)
}

/// The declaration of a nullable, unpartitioned, readable text column.
fn default_declaration(name: &str) -> ColumnDeclaration {
    declaring(nullable_field(&name.to_lowercase(), "utf8"))
}

/// The declaration of an unpartitioned, readable column of the source field `source_type`.
pub(crate) fn declaring(source_type: LogicalField) -> ColumnDeclaration {
    ColumnDeclaration {
        source_type,
        partition: None,
        refused: None,
    }
}

impl VirtualTableBuilder {
    /// The dotted catalog identifier its identifier note records.
    pub(crate) fn identifier(mut self, dotted: &str) -> Self {
        self.identifier = dotted.to_string();
        self
    }

    /// A column with the default declaration: a nullable, readable text field under the column's
    /// lower-cased name.
    pub(crate) fn column(self, name: &str, exa_type: ExasolType) -> Self {
        let declaration = default_declaration(name);
        self.declaration(name, exa_type, declaration)
    }

    /// [`Self::column`] for each of `columns`.
    pub(crate) fn columns<N: AsRef<str>>(self, columns: &[(N, ExasolType)]) -> Self {
        columns.iter().fold(self, |table, (name, exa_type)| {
            table.column(name.as_ref(), *exa_type)
        })
    }

    /// A column whose note declares the source field `field`, such as a binary one.
    pub(crate) fn declared(self, name: &str, exa_type: ExasolType, field: LogicalField) -> Self {
        self.declaration(name, exa_type, declaring(field))
    }

    /// A column whose note records that a pushdown refuses it for `reason`.
    pub(crate) fn refused(self, name: &str, exa_type: ExasolType, reason: &str) -> Self {
        let declaration = ColumnDeclaration {
            refused: Some(reason.to_string()),
            ..default_declaration(name)
        };
        self.declaration(name, exa_type, declaration)
    }

    /// A column whose note places it at `position` among the partition columns.
    pub(crate) fn partition(self, name: &str, exa_type: ExasolType, position: usize) -> Self {
        let declaration = ColumnDeclaration {
            partition: Some(position),
            ..default_declaration(name)
        };
        self.declaration(name, exa_type, declaration)
    }

    /// [`Self::columns`], each column that `refused` names refused for `reason`.
    pub(crate) fn columns_refusing<N: AsRef<str>>(
        self,
        columns: &[(N, ExasolType)],
        refused: &[&str],
        reason: &str,
    ) -> Self {
        columns.iter().fold(self, |table, (name, exa_type)| {
            let name = name.as_ref();
            if refused.contains(&name) {
                table.refused(name, *exa_type, reason)
            } else {
                table.column(name, *exa_type)
            }
        })
    }

    /// A column whose note holds `declaration`, for a fixture that needs one exact note.
    pub(crate) fn declaration(
        mut self,
        name: &str,
        exa_type: ExasolType,
        declaration: ColumnDeclaration,
    ) -> Self {
        self.columns.push((name.to_string(), exa_type, declaration));
        self
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// The Exasol type of the column `name`, compared without regard to case.
    pub(crate) fn column_type(&self, name: &str) -> Option<ExasolType> {
        self.columns
            .iter()
            .find(|(column, _, _)| column.eq_ignore_ascii_case(name))
            .map(|(_, exa_type, _)| *exa_type)
    }

    /// Every column's Exasol type, in column order.
    pub(crate) fn column_types_in_order(&self) -> Vec<ExasolType> {
        self.columns
            .iter()
            .map(|(_, exa_type, _)| *exa_type)
            .collect()
    }

    /// The `involvedTables` entry Exasol sends for the table: its identifier note and each
    /// column's note.
    pub(crate) fn involved_json(&self) -> Json {
        let mut segments: Vec<String> = self.identifier.split('.').map(str::to_string).collect();
        let ident = CatalogTableIdent {
            name: segments.pop().unwrap_or_default(),
            namespace: segments,
        };
        let columns: Vec<Json> = self
            .columns
            .iter()
            .map(|(name, exa_type, declaration)| {
                json!({
                    "name": name,
                    "dataType": exasol_type_to_json(exa_type),
                    "adapterNotes": declaration.encode(),
                })
            })
            .collect();
        json!({"name": self.name, "adapterNotes": iceberg_note(&ident), "columns": columns})
    }

    /// The table as a pushdown request reads it. Panics on a declaration the request model
    /// refuses.
    pub(crate) fn build(&self) -> VirtualTable {
        read_involved(self.involved_json()).unwrap_or_else(|error| panic!("{error:?}"))
    }

    /// [`Self::build`] without the check that the scan can plan from the declarations, for a
    /// type-map fixture whose every column is refused.
    pub(crate) fn build_unchecked(&self) -> VirtualTable {
        VirtualTable {
            name: self.name.clone(),
            source: TableIdentifier::iceberg(self.identifier.clone()),
            columns: self
                .columns
                .iter()
                .map(|(name, exa_type, declaration)| VirtualColumn {
                    name: name.clone(),
                    exa_type: *exa_type,
                    source: declaration.clone(),
                })
                .collect(),
        }
    }
}
