//! A virtual table's identifier note: the table-level `adapterNotes` that records the table's
//! original-cased catalog identifier under `name`. The listing writes it and both pushdown paths
//! read it, so the key and the failure text live here and nowhere else.

use crate::adapter::pushdown::AdapterRequest;
use crate::adapter::tables::catalog_identifier_string;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{CatalogTableIdent, CheckedTable};
use serde_json::{Value as Json, json};

const NOTE_NAME: &str = "name";
const NOTE_GENERIC: &str = "generic";

/// The format of a Lakekeeper generic table, as its identifier note records it.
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

    /// The note spells the format exactly as `as_str` writes it.
    fn of_note(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == value)
    }
}

/// A virtual table's catalog identifier, with the format of a generic table. `None` is an
/// Iceberg table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableIdentifier {
    pub(crate) name: String,
    pub(crate) generic: Option<GenericFormat>,
}

impl TableIdentifier {
    pub(crate) fn checked(&self) -> CheckedTable<'_> {
        match self.generic {
            None => CheckedTable::Iceberg(&self.name),
            Some(_) => CheckedTable::Generic(&self.name),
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
    json!({ NOTE_NAME: catalog_identifier_string(ident), NOTE_GENERIC: format.as_str() })
        .to_string()
}

/// The catalog identifier in the note of the involved table named `table_name`. Members other
/// than `name` and `generic` are ignored. A table without a readable note, or with a `generic`
/// value the listing never writes, fails rather than scan a different or stale table, and the
/// error names the refresh that writes the note.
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
            let generic = match note.get(NOTE_GENERIC) {
                None => None,
                Some(value) => Some(value.as_str().and_then(GenericFormat::of_note)?),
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
