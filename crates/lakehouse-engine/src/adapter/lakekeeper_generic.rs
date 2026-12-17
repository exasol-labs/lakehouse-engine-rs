//! The `LAKEKEEPER` catalog kind: the Iceberg REST kind plus Lakekeeper's Delta and Parquet
//! generic tables. Lives in the engine, not in `lakehouse-catalog`, because a generic table's
//! columns come from its Delta log or Parquet footers, which that crate may not read.

use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use exasol_udf_sdk::error::UdfError;
use futures::{StreamExt, TryStreamExt, stream};
use lakehouse_catalog::{
    CatalogClient, CatalogListing, CatalogTableIdent, ConnectionCreds, GenericTableLoad,
    IcebergRestCatalogClient, LoadedGenericTable, SkipReason, SkippedTable, StaticStoreAddress,
    StorageBackend, TableAdmission, list_lakekeeper_tables, load_generic_table,
    redact_secret_values, with_bucket_region,
};
use object_store::ObjectStore;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::adapter::direct_storage::admit_directory;
use crate::adapter::parquet_directory::DirectoryOptions;
use crate::adapter::pushdown::{DeltaDeclaration, declare_from_storage};
use crate::adapter::table_identity::GenericFormat;
use crate::adapter::tables::catalog_identifier_string;
use crate::scan::ObjectLocation;
use crate::scan::spec::DEFAULT_S3_MAX_CONNECTIONS;
use crate::scan::{build_admission_limited_store, build_table_root_store};

#[cfg(test)]
#[path = "lakekeeper_generic_tests.rs"]
mod tests;

pub(crate) const NEEDS_VENDING: &str =
    "generic tables need use_vended_credentials in the CONNECTION";
const NOT_LOADABLE: &str = "catalog reported it is not a loadable generic table";

/// The Iceberg REST client of the same CONNECTION serves the Iceberg tables and the session.
pub struct LakekeeperCatalogClient {
    iceberg: IcebergRestCatalogClient,
    creds: ConnectionCreds,
    allow_http: bool,
    options: DirectoryOptions,
    metadata_read_concurrency: NonZeroUsize,
    /// The format each listed generic table reported, by dotted identifier, so the loads after a
    /// listing know which identifiers are generic tables.
    listed_generic: Mutex<HashMap<String, Option<String>>>,
}

/// A generic table's root and the vended storage that reads it.
pub(crate) struct GenericStorage {
    pub(crate) table_root: String,
    pub(crate) backend: StorageBackend,
}

impl LakekeeperCatalogClient {
    pub fn new(
        iceberg: IcebergRestCatalogClient,
        creds: ConnectionCreds,
        allow_http: bool,
        options: DirectoryOptions,
        metadata_read_concurrency: NonZeroUsize,
    ) -> Self {
        Self {
            iceberg,
            creds,
            allow_http,
            options,
            metadata_read_concurrency,
            listed_generic: Mutex::default(),
        }
    }

    pub(crate) fn metadata_read_concurrency(&self) -> NonZeroUsize {
        self.metadata_read_concurrency
    }

    pub(crate) fn iceberg(&self) -> &IcebergRestCatalogClient {
        &self.iceberg
    }

    fn listed_generic(&self) -> std::sync::MutexGuard<'_, HashMap<String, Option<String>>> {
        self.listed_generic
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Vending is checked first, so a CONNECTION without it loads no generic table at all. A
    /// fault of this table alone skips it; a failing catalog or storage fails the request.
    async fn admit_generic(
        &self,
        ident: CatalogTableIdent,
        listed_format: Option<String>,
        budget: &ReadBudget,
    ) -> Result<TableAdmission, UdfError> {
        if !self.creds.use_vended_credentials {
            return Ok(skipped(ident, NEEDS_VENDING.to_string()));
        }
        if GenericFormat::of_catalog(listed_format.as_deref().unwrap_or_default()).is_none() {
            return Ok(skipped(ident, unreadable_format(listed_format.as_deref())));
        }
        let load = budget.one_read().await?;
        let session = Box::pin(self.iceberg.session()).await?;
        let table = match Box::pin(load_generic_table(session, &ident, &self.creds)).await? {
            GenericTableLoad::NotFound => return Ok(skipped(ident, NOT_LOADABLE.to_string())),
            GenericTableLoad::Denied(detail) => return Ok(skipped(ident, detail)),
            GenericTableLoad::Loaded(table) => table,
        };
        drop(load);
        // The load is authoritative: the format may have changed since the listing.
        let Some(format) = GenericFormat::of_catalog(&table.format) else {
            return Ok(skipped(ident, unreadable_format(Some(&table.format))));
        };
        let name = catalog_identifier_string(&ident);
        let backend = match vended_backend(&table, &self.creds, self.allow_http) {
            Ok(backend) => backend,
            Err(UdfError::User(detail)) => return Ok(skipped(ident, detail)),
            Err(error) => return Err(error),
        };
        let _files = budget.file_phase(format).await?;
        let storage = Box::pin(placed_storage(&name, &table, backend)).await?;
        let secrets = storage.backend.secret_values();
        let named =
            |error: UdfError| generic_table_error(&name, &table.base_location, error, &secrets);
        let store = storage
            .store_for(format, self.metadata_read_concurrency)
            .map_err(named)?;
        Box::pin(self.declare_files(format, ident, table.doc.clone(), &storage, store))
            .await
            .map_err(named)
    }

    /// The columns of a generic table of `format`, read from its files in `store`.
    pub(crate) async fn declare_files(
        &self,
        format: GenericFormat,
        ident: CatalogTableIdent,
        doc: Option<String>,
        storage: &GenericStorage,
        store: Arc<dyn ObjectStore>,
    ) -> Result<TableAdmission, UdfError> {
        match format {
            GenericFormat::Delta => {
                // Boxed: the nested log-read future otherwise exceeds clippy's layout query depth.
                let declaration = Box::pin(declare_from_storage(
                    &storage.table_root,
                    &storage.backend,
                    store,
                    ident.clone(),
                    doc,
                ))
                .await?;
                Ok(match declaration {
                    DeltaDeclaration::Declared(declared) => TableAdmission::Admitted(*declared),
                    DeltaDeclaration::Refused(reason) => {
                        skipped(ident, format!("Delta log cannot be read: {reason}"))
                    }
                })
            }
            GenericFormat::Parquet => {
                let location = ObjectLocation::from_raw(&storage.table_root)?;
                let admission = Box::pin(admit_directory(
                    &store,
                    &location,
                    self.options,
                    self.metadata_read_concurrency,
                    ident,
                ))
                .await?;
                Ok(match admission {
                    TableAdmission::Admitted(mut declared) => {
                        declared.comment = doc;
                        TableAdmission::Admitted(declared)
                    }
                    skipped => skipped,
                })
            }
        }
    }
}

impl GenericStorage {
    /// A Delta log reader's store is bounded by connections, a directory listing's store
    /// admits `concurrency` footer reads at a time.
    pub(crate) fn store_for(
        &self,
        format: GenericFormat,
        concurrency: NonZeroUsize,
    ) -> Result<Arc<dyn ObjectStore>, UdfError> {
        let secrets = self.backend.secret_values();
        match format {
            GenericFormat::Delta => build_table_root_store(
                &self.backend,
                &self.table_root,
                DEFAULT_S3_MAX_CONNECTIONS,
                &secrets,
            ),
            GenericFormat::Parquet => {
                let location = ObjectLocation::from_raw(&self.table_root)?;
                build_admission_limited_store(
                    &self.backend,
                    location.store_root(),
                    concurrency,
                    &secrets,
                )
            }
        }
    }
}

/// The vended storage of a loaded generic table, which never falls back to the CONNECTION's
/// static keys. Every failure names the table and its `base-location`.
pub(crate) async fn generic_storage(
    name: &str,
    table: &LoadedGenericTable,
    creds: &ConnectionCreds,
    allow_http: bool,
) -> Result<GenericStorage, UdfError> {
    let backend = vended_backend(table, creds, allow_http)
        .map_err(|error| generic_table_error(name, &table.base_location, error, &[]))?;
    placed_storage(name, table, backend).await
}

/// The table's own credential and location, before any storage request: a failure here is a
/// fault of this table alone.
fn vended_backend(
    table: &LoadedGenericTable,
    creds: &ConnectionCreds,
    allow_http: bool,
) -> Result<StorageBackend, UdfError> {
    if table.base_location.trim().is_empty() {
        return Err(UdfError::User("its base-location is empty".into()));
    }
    table.vended_storage(allow_http, &StaticStoreAddress::from(creds))
}

/// Places the bucket's region, which may ask the storage.
async fn placed_storage(
    name: &str,
    table: &LoadedGenericTable,
    backend: StorageBackend,
) -> Result<GenericStorage, UdfError> {
    let location = table.base_location.trim();
    let backend = with_bucket_region(backend, location)
        .await
        .map_err(|error| generic_table_error(name, location, error, &[]))?;
    Ok(GenericStorage {
        table_root: location.to_string(),
        backend,
    })
}

/// `METADATA_READ_CONCURRENCY` across one listing's generic tables: a catalog load and a Delta
/// table's log read count as one read each, and a Parquet table's footer reads hold the whole budget.
pub(crate) struct ReadBudget {
    permits: Semaphore,
    size: u32,
}

impl ReadBudget {
    pub(crate) fn new(size: NonZeroUsize) -> Self {
        let size = u32::try_from(size.get()).unwrap_or(u32::MAX);
        Self {
            permits: Semaphore::new(size as usize),
            size,
        }
    }

    pub(crate) async fn one_read(&self) -> Result<SemaphorePermit<'_>, UdfError> {
        self.permits.acquire().await.map_err(closed_budget)
    }

    /// The kernel reads a Delta log's commits in parallel whatever it holds, so a Delta table
    /// takes one permit; a Parquet directory may issue `size` footer reads itself (#765).
    pub(crate) async fn file_phase(
        &self,
        format: GenericFormat,
    ) -> Result<SemaphorePermit<'_>, UdfError> {
        match format {
            GenericFormat::Delta => self.one_read().await,
            GenericFormat::Parquet => self.every_read().await,
        }
    }

    async fn every_read(&self) -> Result<SemaphorePermit<'_>, UdfError> {
        self.permits
            .acquire_many(self.size)
            .await
            .map_err(closed_budget)
    }
}

fn closed_budget(_: tokio::sync::AcquireError) -> UdfError {
    UdfError::User("the metadata read budget of this listing was closed".into())
}

fn generic_table_error(name: &str, location: &str, error: UdfError, secrets: &[&str]) -> UdfError {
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

fn unreadable_format(format: Option<&str>) -> String {
    match format {
        Some(format) => format!(
            "generic table format '{format}' is not readable; readable formats are delta and parquet"
        ),
        None => "generic table reports no format; readable formats are delta and parquet".into(),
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
            let listing = Box::pin(list_lakekeeper_tables(
                session,
                &namespace,
                &self.creds,
                self.metadata_read_concurrency,
            ))
            .await?;
            let mut listed_generic = self.listed_generic();
            let mut idents = listing.iceberg;
            for generic in listing.generic {
                listed_generic.insert(catalog_identifier_string(&generic.ident), generic.format);
                idents.push(generic.ident);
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
            let budget = ReadBudget::new(self.metadata_read_concurrency);
            let admissions = stream::iter(generic)
                .map(|(ident, format)| self.admit_generic(ident, format, &budget))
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
