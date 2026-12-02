use std::collections::BTreeMap;
use std::sync::Arc;

use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{
    CatalogCommits, CatalogTable, StaticStoreAddress, StorageBackend, UnityCatalogSession,
    resolve_uc_vended_storage, with_bucket_region,
};
use object_store::ObjectStore;

use super::{ConnectionStorage, checked_storage_location, redacted};
use crate::adapter::tables::catalog_identifier_string;
use crate::scan::build_table_root_store;
use crate::scan::spec::{DEFAULT_S3_MAX_CONNECTIONS, LogicalField};

#[cfg(test)]
#[path = "unity_table_storage_tests.rs"]
mod tests;

/// Planning never writes, so it asks for a read-scoped credential.
const READ_OPERATION: &str = "READ";

/// One Unity table's checked root and read backend: the single owner of the no-fallback
/// vending rule across every Unity-hosted format.
pub(in crate::adapter::pushdown) struct UnityTableStorage<'a> {
    session: &'a UnityCatalogSession,
    table: &'a CatalogTable,
    connection: ConnectionStorage<'a>,
}

impl<'a> UnityTableStorage<'a> {
    pub(in crate::adapter::pushdown) fn new(
        session: &'a UnityCatalogSession,
        table: &'a CatalogTable,
        connection: ConnectionStorage<'a>,
    ) -> Self {
        Self {
            session,
            table,
            connection,
        }
    }

    /// The table root, the backend that reads it, and a store over it. A store error is redacted
    /// against that backend's secrets, because this layer decided which credential it carries.
    pub(super) async fn open_store(
        &self,
    ) -> Result<(&'a str, StorageBackend, Arc<dyn ObjectStore>), UdfError> {
        let table_root = checked_storage_location(self.table, "Unity Catalog")?;
        let effective_storage = self.effective_storage(table_root).await?;
        let secrets = effective_storage.secret_values();
        let store = build_table_root_store(
            &effective_storage,
            table_root,
            DEFAULT_S3_MAX_CONNECTIONS,
            &secrets,
        )
        .map_err(|error| redacted(error, &secrets))?;
        Ok((table_root, effective_storage, store))
    }

    /// Under vending, a table with no (or an empty) vending key fails rather than falling
    /// back to the static credential.
    async fn effective_storage(&self, table_root: &str) -> Result<StorageBackend, UdfError> {
        let ConnectionStorage {
            storage,
            creds,
            allow_http,
        } = self.connection;
        if !creds.use_vended_credentials {
            return Ok(storage.clone());
        }

        let vending_key = self
            .table
            .vended_credential_key
            .as_deref()
            .filter(|key| !key.trim().is_empty())
            .ok_or_else(|| {
                UdfError::User(format!(
                    "USE_VENDED_CREDENTIALS is enabled, but Unity Catalog reported no \
                     storage-credential vending key for table {}; reading it through the \
                     CONNECTION's static credential instead would use a credential the \
                     operator did not select for this table",
                    self.table_name()
                ))
            })?;

        let vended = self
            .session
            .temporary_table_credentials(vending_key, READ_OPERATION)
            .await?;
        let backend = resolve_uc_vended_storage(
            &vended,
            table_root,
            allow_http,
            &StaticStoreAddress::from(creds),
        )?;
        with_bucket_region(backend, table_root).await
    }

    /// Whether the table's Unity Catalog entry names it catalog-managed, so its commits are
    /// worth loading before its log.
    pub(super) fn names_catalog_managed(&self) -> bool {
        is_catalog_managed(&self.table.properties)
    }

    /// The catalog, not `_delta_log/`, is the source of truth for a catalog-managed table's
    /// latest version. `None` when Unity Catalog reports no ratified version.
    pub(super) async fn catalog_commits(&self) -> Result<Option<CatalogCommits>, UdfError> {
        self.session.catalog_commits(&self.table.ident).await
    }

    /// Read from the properties the table load already carries, so it costs no request.
    pub(super) fn distinct_counts(&self) -> PropertyDistinctCounts {
        PropertyDistinctCounts::of(&self.table.properties)
    }

    fn table_name(&self) -> String {
        catalog_identifier_string(&self.table.ident)
    }
}

/// Unity Catalog names a table's enabled Delta features as `delta.feature.<name>` properties.
fn is_catalog_managed(properties: &BTreeMap<String, String>) -> bool {
    [
        "delta.feature.catalogManaged",
        "delta.feature.catalogOwned-preview",
    ]
    .iter()
    .any(|key| properties.contains_key(*key))
}

const COLUMN_STATISTICS_PREFIX: &str = "spark.sql.statistics.colStats.";
const DISTINCT_COUNT_SUFFIX: &str = ".distinctCount";

/// The `distinctCount` column statistics Spark records in a Unity table's properties, keyed by
/// the column's catalog name.
#[derive(Debug, Clone, Default)]
pub(super) struct PropertyDistinctCounts(BTreeMap<String, u64>);

impl PropertyDistinctCounts {
    fn of(properties: &BTreeMap<String, String>) -> Self {
        Self(
            properties
                .iter()
                .filter_map(|(key, value)| {
                    let column = key
                        .strip_prefix(COLUMN_STATISTICS_PREFIX)?
                        .strip_suffix(DISTINCT_COUNT_SUFFIX)?;
                    Some((column.to_string(), value.parse().ok()?))
                })
                .collect(),
        )
    }

    pub(super) fn answer(&self, columns: &[&LogicalField]) -> Vec<Option<u64>> {
        columns
            .iter()
            .map(|field| self.0.get(&field.name).copied())
            .collect()
    }
}
