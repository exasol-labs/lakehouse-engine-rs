//! A virtual table's identifier note: the table-level `adapterNotes` that records the table's
//! original-cased catalog identifier under `name`. The listing writes it and both pushdown paths
//! read it, so the key and the failure text live here and nowhere else.

use crate::adapter::catalog_kind::CatalogKind;
use crate::adapter::tables::catalog_identifier_string;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{CatalogTableIdent, TableFormat, TableIdentifier};
use serde_json::{Value as Json, json};
use vs_expression::InvolvedTable;

const NOTE_NAME: &str = "name";
const NOTE_FORMAT: &str = "format";
const DELTA: &str = "delta";
const PARQUET: &str = "parquet";
const FILES: &str = "files";
const ICEBERG: &str = "iceberg";

/// A readable format of a Lakekeeper generic table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GenericFormat {
    Delta,
    Parquet,
    Files,
}

impl GenericFormat {
    /// The catalog's `format` string, compared without regard to case. Every format but
    /// `iceberg`, `delta`, and `parquet` is a file table; an empty one is none.
    pub(crate) fn of_catalog(format: &str) -> Option<Self> {
        match format.trim().to_ascii_lowercase().as_str() {
            "" | ICEBERG => None,
            DELTA => Some(Self::Delta),
            PARQUET => Some(Self::Parquet),
            _ => Some(Self::Files),
        }
    }
}

/// The note the listing attaches to the virtual table of `ident`. Only under the Lakekeeper kind
/// is a Delta or Parquet table a generic one, whose note also records its format.
pub(crate) fn encode_identifier_note(
    kind: CatalogKind,
    format: TableFormat,
    ident: &CatalogTableIdent,
) -> String {
    let mut note = json!({ NOTE_NAME: catalog_identifier_string(ident) });
    let format = match format {
        TableFormat::Delta => Some(DELTA),
        TableFormat::Parquet => Some(PARQUET),
        TableFormat::Files => Some(FILES),
        TableFormat::Iceberg => None,
    };
    if let (CatalogKind::Lakekeeper, Some(format)) = (kind, format) {
        note[NOTE_FORMAT] = json!(format);
    }
    note.to_string()
}

/// The catalog identifier in the note of the involved table `table`. Members other than `name`
/// and `format` are ignored. A table without a readable note, or with a `format` that is not a
/// string, fails rather than scan a different or stale table, and the error names the refresh
/// that writes the note.
pub(crate) fn read_identifier(table: &InvolvedTable) -> Result<TableIdentifier, UdfError> {
    table
        .adapter_notes
        .as_deref()
        .and_then(|note| serde_json::from_str::<Json>(note).ok())
        .and_then(|note| {
            let name = note.get(NOTE_NAME)?.as_str()?.to_string();
            let format = match note.get(NOTE_FORMAT) {
                None => None,
                Some(value) => Some(value.as_str()?.to_ascii_lowercase()),
            };
            // `iceberg` loads through the Iceberg REST `loadTable`, as an absent format does.
            let generic = format.as_deref().is_some_and(|format| format != ICEBERG);
            let file_table = format.as_deref() == Some(FILES);
            Some(TableIdentifier {
                name,
                generic,
                file_table,
            })
        })
        .ok_or_else(|| no_identifier_note(&table.name))
}

/// The failure of a virtual table named `table_name` whose identifier the request does not carry,
/// also for a name that matches no involved table.
pub(crate) fn no_identifier_note(table_name: &str) -> UdfError {
    UdfError::User(format!(
        "pushdown: virtual table '{table_name}' has no readable identifier note; run ALTER \
         VIRTUAL SCHEMA ... REFRESH to write it"
    ))
}

#[cfg(test)]
#[path = "table_identity_tests.rs"]
pub(crate) mod tests;
