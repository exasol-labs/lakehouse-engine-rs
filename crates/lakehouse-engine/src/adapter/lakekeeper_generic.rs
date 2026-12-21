//! The `LAKEKEEPER` catalog kind: the Iceberg REST kind plus Lakekeeper's generic tables, Delta,
//! Parquet, and file tables of every other format. Lives in the engine, not in
//! `lakehouse-catalog`, because a generic table's columns come from its Delta log, its Parquet
//! footers, or the engine's fixed file-table columns, which that crate may not know.

use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use exasol_udf_sdk::error::UdfError;
use futures::{StreamExt, TryStreamExt, stream};
use lakehouse_catalog::{
    AdlsCred, CatalogClient, CatalogColumn, CatalogListing, CatalogTable, CatalogTableIdent,
    CatalogTableType, ColumnSourceType, ConnectionCreds, GenericTableFault,
    IcebergRestCatalogClient, SkipReason, SkippedTable, StaticStoreAddress, StorageBackend,
    TableAdmission, TableFormat, list_lakekeeper_tables, load_generic_table, redact_secret_values,
    with_bucket_region,
};
use object_store::ObjectStore;
use tokio::sync::RwLock;

use crate::adapter::column_notes::ColumnDeclaration;
use crate::adapter::direct_storage::admit_directory;
use crate::adapter::parquet_directory::DirectoryOptions;
use crate::adapter::pushdown::{DeltaDeclaration, declare_from_storage};
use crate::adapter::table_identity::GenericFormat;
use crate::adapter::tables::catalog_identifier_string;
use crate::scan::file_attributes::file_table_fields;
use crate::scan::{ObjectLocation, build_admission_limited_store};

#[cfg(test)]
#[path = "lakekeeper_generic_tests.rs"]
mod tests;

/// A CONNECTION SAS may reach beyond the table, and an ADLS `FILE_URL` would carry it whole.
const CONNECTION_SAS: &str = "a file table on ADLS needs an account key or vended \
                              credentials in the CONNECTION: a FILE_URL would carry the CONNECTION's SAS, \
                              which may reach beyond the table";

/// The Iceberg REST client of the same CONNECTION serves the Iceberg tables and the session.
pub struct LakekeeperCatalogClient {
    iceberg: IcebergRestCatalogClient,
    creds: ConnectionCreds,
    /// The CONNECTION's static or assumed-role storage, which a table reads without vending.
    storage: StorageBackend,
    allow_http: bool,
    options: DirectoryOptions,
    metadata_read_concurrency: NonZeroUsize,
    /// The format each listed generic table reported, by dotted identifier, so the loads after a
    /// listing know which identifiers are generic tables.
    listed_generic: Mutex<HashMap<String, Option<String>>>,
}

/// A loaded generic table, and the store its files are read through.
pub(crate) struct GenericTable {
    pub(crate) format: GenericFormat,
    pub(crate) root: String,
    pub(crate) backend: StorageBackend,
    pub(crate) store: Arc<dyn ObjectStore>,
    doc: Option<String>,
}

impl LakekeeperCatalogClient {
    pub fn new(
        iceberg: IcebergRestCatalogClient,
        creds: ConnectionCreds,
        storage: StorageBackend,
        allow_http: bool,
        options: DirectoryOptions,
        metadata_read_concurrency: NonZeroUsize,
    ) -> Self {
        Self {
            iceberg,
            creds,
            storage,
            allow_http,
            options,
            metadata_read_concurrency,
            listed_generic: Mutex::default(),
        }
    }

    pub(crate) fn iceberg(&self) -> &IcebergRestCatalogClient {
        &self.iceberg
    }

    fn listed_generic(&self) -> std::sync::MutexGuard<'_, HashMap<String, Option<String>>> {
        self.listed_generic
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Loads the generic table and opens its storage as an Iceberg table's: with the vended
    /// credential when the CONNECTION vends, else with the CONNECTION's own storage. The inner
    /// error is a fault of this table alone, which a listing skips and a query reports; a
    /// failing catalog or storage is the outer error.
    pub(crate) async fn open_generic(
        &self,
        ident: &CatalogTableIdent,
    ) -> Result<Result<GenericTable, GenericTableFault>, UdfError> {
        let session = Box::pin(self.iceberg.session()).await?;
        let loaded = match Box::pin(load_generic_table(session, ident, &self.creds)).await? {
            Ok(loaded) => loaded,
            Err(fault) => return Ok(Err(fault)),
        };
        let Some(format) = GenericFormat::of_catalog(&loaded.table.format) else {
            return Ok(Err(GenericTableFault::Stale(unlisted_format(Some(
                &loaded.table.format,
            )))));
        };
        let root = loaded.table.base_location.trim();
        if root.is_empty() {
            return Ok(Err(GenericTableFault::Refused(
                "its base-location is empty".into(),
            )));
        }
        let named = |error| generic_table_error(ident, root, error, &[]);
        let backend = if self.creds.use_vended_credentials {
            let address = StaticStoreAddress::from(&self.creds);
            let backend = match loaded.vended_storage(self.allow_http, &address) {
                Ok(backend) => backend,
                Err(UdfError::User(reason)) => return Ok(Err(GenericTableFault::Refused(reason))),
                Err(error) => return Err(error),
            };
            if let (GenericFormat::Files, Some(sas)) = (format, adls_sas(&backend))
                && let Err(reason) = admits_vended_sas(sas)
            {
                return Ok(Err(GenericTableFault::Refused(reason)));
            }
            with_bucket_region(backend, root).await.map_err(named)?
        } else {
            if format == GenericFormat::Files && adls_sas(&self.storage).is_some() {
                return Ok(Err(GenericTableFault::Refused(CONNECTION_SAS.into())));
            }
            self.storage.clone()
        };
        let store = build_admission_limited_store(
            &backend,
            ObjectLocation::from_raw(root).map_err(named)?.store_root(),
            self.metadata_read_concurrency,
            &backend.secret_values(),
        )?;
        Ok(Ok(GenericTable {
            format,
            root: root.to_string(),
            backend,
            store,
            doc: loaded.table.doc,
        }))
    }

    /// `reads` keeps one listing within `METADATA_READ_CONCURRENCY`: a load and a Delta table's log
    /// count as one read each, and a Parquet table's footers, which alone may take them all,
    /// exclude every other read.
    async fn admit_generic(
        &self,
        ident: CatalogTableIdent,
        listed_format: Option<String>,
        reads: &RwLock<()>,
    ) -> Result<TableAdmission, UdfError> {
        if GenericFormat::of_catalog(listed_format.as_deref().unwrap_or_default()).is_none() {
            return Ok(skipped(ident, unlisted_format(listed_format.as_deref())));
        }
        let load = reads.read().await;
        let table = match Box::pin(self.open_generic(&ident)).await? {
            Ok(table) => table,
            Err(GenericTableFault::Stale(reason) | GenericTableFault::Refused(reason)) => {
                return Ok(skipped(ident, reason));
            }
        };
        let _footers = if table.format == GenericFormat::Parquet {
            drop(load);
            Some(reads.write().await)
        } else {
            None
        };
        // Boxed: the nested log-read future otherwise exceeds clippy's layout query depth.
        Box::pin(self.declare_files(&table, ident.clone()))
            .await
            .map_err(|error| {
                generic_table_error(&ident, &table.root, error, &table.backend.secret_values())
            })
    }

    /// The table's columns: a Delta or Parquet table's read from its files, a file table's fixed.
    async fn declare_files(
        &self,
        table: &GenericTable,
        ident: CatalogTableIdent,
    ) -> Result<TableAdmission, UdfError> {
        let mut admission = match table.format {
            GenericFormat::Delta => {
                let store = Arc::clone(&table.store);
                match declare_from_storage(&table.root, &table.backend, store, ident.clone())
                    .await?
                {
                    DeltaDeclaration::Declared(declared) => TableAdmission::Admitted(*declared),
                    DeltaDeclaration::Refused(reason) => {
                        skipped(ident, format!("Delta log cannot be read: {reason}"))
                    }
                }
            }
            GenericFormat::Parquet => {
                admit_directory(
                    &table.store,
                    &ObjectLocation::from_raw(&table.root)?,
                    self.options,
                    self.metadata_read_concurrency,
                    ident,
                )
                .await?
            }
            GenericFormat::Files => TableAdmission::Admitted(file_table(ident, &table.root)),
        };
        if let TableAdmission::Admitted(declared) = &mut admission {
            declared.comment = table.doc.clone();
        }
        Ok(admission)
    }
}

fn generic_table_error(
    ident: &CatalogTableIdent,
    location: &str,
    error: UdfError,
    secrets: &[&str],
) -> UdfError {
    let name = catalog_identifier_string(ident);
    UdfError::User(redact_secret_values(
        &format!("generic table '{name}' at '{location}' cannot be read: {error}"),
        secrets,
    ))
}

fn skipped(ident: CatalogTableIdent, detail: String) -> TableAdmission {
    TableAdmission::Skipped(SkippedTable {
        ident,
        reason: SkipReason::GenericTable { detail },
    })
}

/// Only a missing format and `iceberg` are no generic table this kind reads.
fn unlisted_format(format: Option<&str>) -> String {
    match format.map(str::trim).filter(|format| !format.is_empty()) {
        Some(format) => format!(
            "generic table format '{format}' is not readable as a generic table; register it as \
             an Iceberg table"
        ),
        None => "generic table reports no format".into(),
    }
}

/// A file table's fixed columns; its files are listed only when a query reads it.
fn file_table(ident: CatalogTableIdent, root: &str) -> CatalogTable {
    let columns = file_table_fields()
        .into_iter()
        .map(|(field, partition)| CatalogColumn {
            name: field.name.clone(),
            source_type: ColumnSourceType::Parquet(field.arrow_type.clone()),
            declaration: Some(
                ColumnDeclaration {
                    source_type: field,
                    partition,
                    refused: None,
                }
                .encode(),
            ),
            comment: None,
        })
        .collect();
    CatalogTable {
        ident,
        table_type: CatalogTableType::Table,
        storage_location: Some(root.to_string()),
        format: TableFormat::Files,
        vended_credential_key: None,
        partition_columns: Vec::new(),
        columns,
        metadata_location: None,
        properties: Default::default(),
        comment: None,
    }
}

fn adls_sas(backend: &StorageBackend) -> Option<&str> {
    match backend {
        StorageBackend::Adls {
            cred: AdlsCred::Sas(sas),
            ..
        } => Some(sas),
        _ => None,
    }
}

/// An ADLS `FILE_URL` carries the vended SAS, so it may grant nothing beyond what a `SELECT` on
/// the table does: read and list. The reason names the permission letters, never the SAS.
fn admits_vended_sas(sas: &str) -> Result<(), String> {
    const NEEDS_READ_ONLY: &str = "a file table on ADLS needs a read-only Lakekeeper principal";
    let permissions = sas
        .trim_start_matches('?')
        .split('&')
        .find_map(|pair| pair.strip_prefix("sp="))
        // The Azure SAS permission letters; any other character makes `sp` unreadable.
        .filter(|sp| !sp.is_empty() && sp.chars().all(|c| "racwdxyltfmeopi".contains(c)));
    match permissions {
        Some(letters) if letters.chars().all(|c| matches!(c, 'r' | 'l')) => Ok(()),
        Some(letters) => Err(format!(
            "the vended SAS permits more than read and list (permissions '{letters}'); \
             {NEEDS_READ_ONLY}"
        )),
        None => Err(format!(
            "the permissions of the vended SAS cannot be read, so it may permit more than read \
             and list; {NEEDS_READ_ONLY}"
        )),
    }
}

impl CatalogClient for LakekeeperCatalogClient {
    /// Iceberg tables first, then generic tables, each in listing order, from one namespace walk.
    fn list_table_idents(
        &self,
        namespace: &[String],
    ) -> Pin<Box<dyn Future<Output = Result<Vec<CatalogTableIdent>, UdfError>> + Send + '_>> {
        let namespace = namespace.to_vec();
        Box::pin(async move {
            let session = Box::pin(self.iceberg.session()).await?;
            let (mut idents, generic) = Box::pin(list_lakekeeper_tables(
                session,
                &namespace,
                &self.creds,
                self.metadata_read_concurrency,
            ))
            .await?;
            let mut listed_generic = self.listed_generic();
            for (ident, format) in generic {
                listed_generic.insert(catalog_identifier_string(&ident), format);
                idents.push(ident);
            }
            Ok(idents)
        })
    }

    fn load_listed_tables(
        &self,
        idents: &[CatalogTableIdent],
    ) -> Pin<Box<dyn Future<Output = Result<CatalogListing, UdfError>> + Send + '_>> {
        let (mut generic, mut iceberg) = (Vec::new(), Vec::new());
        {
            let listed_generic = self.listed_generic();
            for ident in idents {
                match listed_generic.get(&catalog_identifier_string(ident)) {
                    Some(format) => generic.push((ident.clone(), format.clone())),
                    None => iceberg.push(ident.clone()),
                }
            }
        }
        Box::pin(async move {
            // One branch after the other, so the two never add their read budgets together.
            let mut listing = self.iceberg.load_listed_tables(&iceberg).await?;
            let reads = RwLock::new(());
            let admissions = stream::iter(generic)
                .map(|(ident, format)| self.admit_generic(ident, format, &reads))
                .buffered(self.metadata_read_concurrency.get())
                .try_collect::<Vec<TableAdmission>>()
                .await?;
            let generic: CatalogListing = admissions.into_iter().collect();
            listing.tables.extend(generic.tables);
            listing.skipped.extend(generic.skipped);
            Ok(listing)
        })
    }

    fn catalog_prefix(&self) -> Option<String> {
        self.iceberg.catalog_prefix()
    }
}
