//! A virtual table's identifier note: the table-level `adapterNotes` that records the table's
//! original-cased catalog identifier under `name`. The listing writes it and both pushdown paths
//! read it, so the key and the failure text live here and nowhere else.

use crate::adapter::pushdown::AdapterRequest;
use crate::adapter::tables::catalog_identifier_string;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{CatalogTableIdent, CheckedTable};
use serde_json::{Value as Json, json};

const NOTE_NAME: &str = "name";
const NOTE_FORMAT: &str = "format";
/// The note `format` that loads through the Iceberg REST `loadTable`, as an absent one does.
const ICEBERG_FORMAT: &str = "iceberg";

/// A readable format of a Lakekeeper generic table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GenericFormat {
    Delta,
    Parquet,
}

impl GenericFormat {
    const ALL: [Self; 2] = [Self::Delta, Self::Parquet];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Delta => "delta",
            Self::Parquet => "parquet",
        }
    }

    /// The catalog's `format` string, compared without regard to case.
    pub(crate) fn of_catalog(format: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|known| known.as_str().eq_ignore_ascii_case(format))
    }
}

/// A virtual table's catalog identifier, and whether a note `format` other than Iceberg sends
/// its load to Lakekeeper's generic-table endpoint. The load's own format picks the reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableIdentifier {
    pub(crate) name: String,
    pub(crate) generic: bool,
}

impl TableIdentifier {
    pub(crate) fn checked(&self) -> CheckedTable<'_> {
        if self.generic {
            CheckedTable::Generic(&self.name)
        } else {
            CheckedTable::Iceberg(&self.name)
        }
    }
}

/// The note the listing attaches to the virtual table of `ident`.
pub fn encode_identifier_note(ident: &CatalogTableIdent) -> String {
    json!({ NOTE_NAME: catalog_identifier_string(ident) }).to_string()
}

/// The note the listing attaches to the virtual table of a generic table.
pub(crate) fn encode_generic_identifier_note(
    ident: &CatalogTableIdent,
    format: GenericFormat,
) -> String {
    json!({ NOTE_NAME: catalog_identifier_string(ident), NOTE_FORMAT: format.as_str() }).to_string()
}

/// The catalog identifier in the note of the involved table named `table_name`. Members other
/// than `name` and `format` are ignored. A table without a readable note, or with a `format`
/// that is not a string, fails rather than scan a different or stale table, and the error names
/// the refresh that writes the note.
pub(crate) fn read_identifier(
    request: &AdapterRequest,
    table_name: &str,
) -> Result<TableIdentifier, UdfError> {
    request
        .involved_table(table_name)
        .and_then(|table| table.adapter_notes.as_deref())
        .and_then(|note| serde_json::from_str::<Json>(note).ok())
        .and_then(|note| {
            let name = note.get(NOTE_NAME)?.as_str()?.to_string();
            let generic = match note.get(NOTE_FORMAT) {
                None => false,
                Some(value) => !value.as_str()?.eq_ignore_ascii_case(ICEBERG_FORMAT),
            };
            Some(TableIdentifier { name, generic })
        })
        .ok_or_else(|| {
            UdfError::User(format!(
                "pushdown: virtual table '{table_name}' has no readable identifier note; \
                 run ALTER VIRTUAL SCHEMA ... REFRESH to write it"
            ))
        })
}

#[cfg(test)]
#[path = "table_identity_tests.rs"]
mod tests;
