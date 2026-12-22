use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;

use aws_sdk_glue::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_glue::types::{Column, ColumnStatisticsData, Table, TableAttributes};
use exasol_udf_sdk::error::UdfError;
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::io::FileIO;

use crate::client::iceberg_catalog_table;
use crate::redaction::redact_error_text;
use crate::sigv4::required_signing_region;
use crate::{
    CatalogClient, CatalogColumn, CatalogListing, CatalogPartition, CatalogTable,
    CatalogTableIdent, ColumnSourceType, ConnectionCreds, ListingError, PartitionFormat,
    SkipReason, SkippedTable, StorageBackend, TableAdmission, TableFormat,
    catalog_identifier_string, read_iceberg_metadata_file,
};

use super::partitions::neutral_partition;
use super::routing::{Route, route};
use super::sdk::{NOT_FOUND_CODE, catalog_id, error_text, glue_client, next_page_token};
use super::trim_location;

/// Glue Data Catalog metadata as neutral tables and partitions. A clone shares the clients.
#[derive(Clone)]
pub struct GlueCatalogSession {
    client: aws_sdk_glue::Client,
    storage: StorageBackend,
    /// Built once, so every metadata read of the session shares one client per bucket.
    file_io: FileIO,
    catalog_id: Option<String>,
    secrets: Vec<String>,
    metadata_read_concurrency: NonZeroUsize,
}

impl GlueCatalogSession {
    /// Issues no request. Fails when no signing region resolves for `address`.
    pub fn new(
        address: &str,
        storage: StorageBackend,
        creds: ConnectionCreds,
        metadata_read_concurrency: NonZeroUsize,
    ) -> Result<Self, UdfError> {
        let region = required_signing_region(&creds, address)?;
        let secrets = creds
            .key_secret_values()
            .into_iter()
            .chain(storage.secret_values())
            .map(str::to_string)
            .collect();
        Ok(Self {
            client: glue_client(address, &creds, region),
            file_io: storage.file_io(),
            storage,
            catalog_id: catalog_id(&creds.warehouse),
            secrets,
            metadata_read_concurrency,
        })
    }

    pub fn metadata_read_concurrency(&self) -> NonZeroUsize {
        self.metadata_read_concurrency
    }

    /// The FileIO that reads the session's tables with the CONNECTION's static storage.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// The registered partitions of a Parquet table, each value keyed by its partition column.
    /// An unpartitioned table registers none, so it reads as one partition at its own location.
    pub async fn partitions(
        &self,
        table: &CatalogTable,
    ) -> Result<Vec<CatalogPartition>, UdfError> {
        let ident = &table.ident;
        if table.partition_columns.is_empty() {
            let location = table.storage_location.clone().ok_or_else(|| {
                UdfError::User(format!(
                    "Glue table '{}' declares no storage location",
                    catalog_identifier_string(ident)
                ))
            })?;
            return Ok(vec![CatalogPartition {
                values: BTreeMap::new(),
                location,
                format: PartitionFormat::Parquet,
            }]);
        }
        let database = glue_database(&ident.namespace)?;
        let name = catalog_identifier_string(ident);
        let mut partitions = Vec::new();
        let mut token = None;
        loop {
            let page = self
                .client
                .get_partitions()
                .set_catalog_id(self.catalog_id.clone())
                .database_name(database)
                .table_name(&ident.name)
                .exclude_column_schema(true)
                .set_next_token(token.take())
                .send()
                .await
                .map_err(|error| self.glue_error("GetPartitions", &table_subject(ident), &error))?;
            for partition in page.partitions() {
                partitions.push(
                    neutral_partition(&name, &table.partition_columns, partition)
                        .map_err(|message| UdfError::User(self.redact(&message)))?,
                );
            }
            token = next_page_token(page.next_token(), page.partitions().len());
            if token.is_none() {
                return Ok(partitions);
            }
        }
    }

    /// The distinct count of each of `columns`, in their order, from Glue's column statistics.
    /// A column without statistics, or whose statistics hold no distinct count (boolean,
    /// binary), has none. Glue answers a partition key like any other column.
    pub async fn column_distinct_counts(
        &self,
        ident: &CatalogTableIdent,
        columns: &[&str],
    ) -> Result<Vec<Option<u64>>, UdfError> {
        let database = glue_database(&ident.namespace)?;
        let subject = table_subject(ident);
        let mut counts = BTreeMap::new();
        for chunk in columns.chunks(MAX_STATISTICS_COLUMNS) {
            let answer = self
                .client
                .get_column_statistics_for_table()
                .set_catalog_id(self.catalog_id.clone())
                .database_name(database)
                .table_name(&ident.name)
                .set_column_names(Some(chunk.iter().map(ToString::to_string).collect()))
                .send()
                .await
                .map_err(|error| {
                    self.glue_error("GetColumnStatisticsForTable", &subject, &error)
                })?;
            if let Some(failed) = answer.errors().iter().find(|failed| {
                failed.error().and_then(|detail| detail.error_code()) != Some(NOT_FOUND_CODE)
            }) {
                let detail = failed.error();
                return Err(UdfError::User(self.redact(&format!(
                    "Glue GetColumnStatisticsForTable failed for {subject}, column '{}': {}: {}",
                    failed.column_name().unwrap_or_default(),
                    detail.and_then(|d| d.error_code()).unwrap_or("(no code)"),
                    detail.and_then(|d| d.error_message()).unwrap_or("(no message)"),
                ))));
            }
            for statistics in answer.column_statistics_list() {
                if let Some(count) = statistics.statistics_data().and_then(distinct_count) {
                    counts.insert(statistics.column_name().to_string(), count);
                }
            }
        }
        Ok(columns
            .iter()
            .map(|column| counts.get(*column).copied())
            .collect())
    }

    /// The table as a pushdown plans it, from `GetTable` alone: an Iceberg table carries its
    /// metadata location and no column, because the Iceberg planner reads the metadata file.
    pub async fn load_table(&self, ident: &CatalogTableIdent) -> Result<CatalogTable, UdfError> {
        let table = self.get_table(ident).await?;
        let route = route_of(&table);
        planned_table(ident.clone(), &table, route)
    }

    async fn tables(
        &self,
        database: &str,
        attributes: Option<Vec<TableAttributes>>,
    ) -> Result<Vec<Table>, UdfError> {
        let mut tables = Vec::new();
        let mut token = None;
        loop {
            let page = self
                .client
                .get_tables()
                .set_catalog_id(self.catalog_id.clone())
                .database_name(database)
                .set_attributes_to_get(attributes.clone())
                .set_next_token(token.take())
                .send()
                .await
                .map_err(|error| {
                    self.glue_error("GetTables", &format!("database '{database}'"), &error)
                })?;
            token = next_page_token(page.next_token(), page.table_list().len());
            tables.extend(page.table_list.unwrap_or_default());
            if token.is_none() {
                return Ok(tables);
            }
        }
    }

    async fn get_table(&self, ident: &CatalogTableIdent) -> Result<Table, UdfError> {
        let database = glue_database(&ident.namespace)?;
        let subject = table_subject(ident);
        self.client
            .get_table()
            .set_catalog_id(self.catalog_id.clone())
            .database_name(database)
            .name(&ident.name)
            .send()
            .await
            .map_err(|error| self.glue_error("GetTable", &subject, &error))?
            .table
            .ok_or_else(|| UdfError::User(format!("Glue GetTable returned no table for {subject}")))
    }

    /// The one admission rule both listings share, so `SKIPPED_TABLES` reads the same after either.
    async fn admit(
        &self,
        ident: CatalogTableIdent,
        table: Table,
    ) -> Result<TableAdmission, UdfError> {
        match route_of(&table) {
            Route::Skip(detail) => Ok(TableAdmission::Skipped(SkippedTable {
                ident,
                reason: SkipReason::NotPlannableGlueTable { detail },
            })),
            route => self
                .listed_table(ident, table, route)
                .await
                .map(TableAdmission::Admitted),
        }
    }

    /// `metadata.json` is the schema authority; Glue's Hive-string column copies are ignored.
    async fn listed_table(
        &self,
        ident: CatalogTableIdent,
        table: Table,
        route: Route,
    ) -> Result<CatalogTable, UdfError> {
        let Route::Iceberg { metadata_location } = route else {
            return planned_table(ident, &table, route);
        };
        let metadata = read_iceberg_metadata_file(
            &self.file_io,
            &self.storage,
            &metadata_location,
            &catalog_identifier_string(&ident),
        )
        .await
        .map_err(|error| UdfError::User(self.redact(&error.to_string())))?;
        Ok(iceberg_catalog_table(
            ident,
            &metadata,
            Some(metadata_location),
        ))
    }

    fn glue_error<E: ProvideErrorMetadata>(
        &self,
        operation: &str,
        subject: &str,
        error: &SdkError<E>,
    ) -> UdfError {
        UdfError::User(self.redact(&error_text(error, operation, subject)))
    }

    fn redact(&self, text: &str) -> String {
        let secrets: Vec<&str> = self.secrets.iter().map(String::as_str).collect();
        redact_error_text(text, &secrets)
    }
}

impl CatalogClient for GlueCatalogSession {
    fn list_tables<'a>(
        &'a self,
        namespace: &[String],
        exposes: &'a (dyn Fn(&CatalogTableIdent) -> bool + Sync),
    ) -> Pin<Box<dyn Future<Output = Result<CatalogListing, ListingError>> + Send + 'a>> {
        let namespace = namespace.to_vec();
        Box::pin(async move {
            let database = glue_database(&namespace)?;
            let tables = self.tables(database, None).await?;
            let admissions: Vec<TableAdmission> = stream::iter(tables)
                .map(|table| {
                    let ident = CatalogTableIdent {
                        namespace: namespace.clone(),
                        name: table.name().to_string(),
                    };
                    (ident, table)
                })
                .filter(|(ident, _)| futures::future::ready(exposes(ident)))
                .map(|(ident, table)| async move {
                    self.admit(ident.clone(), table)
                        .await
                        .map_err(|error| ListingError::Table { ident, error })
                })
                .buffered(self.metadata_read_concurrency.get())
                .try_collect()
                .await?;
            Ok(admissions.into_iter().collect())
        })
    }

    fn list_table_idents(
        &self,
        namespace: &[String],
    ) -> Pin<Box<dyn Future<Output = Result<Vec<CatalogTableIdent>, UdfError>> + Send + '_>> {
        let namespace = namespace.to_vec();
        Box::pin(async move {
            let database = glue_database(&namespace)?;
            let tables = self
                .tables(database, Some(vec![TableAttributes::Name]))
                .await?;
            Ok(tables
                .iter()
                .map(|table| CatalogTableIdent {
                    namespace: namespace.clone(),
                    name: table.name().to_string(),
                })
                .collect())
        })
    }

    fn load_listed_tables(
        &self,
        idents: &[CatalogTableIdent],
    ) -> Pin<Box<dyn Future<Output = Result<CatalogListing, ListingError>> + Send + '_>> {
        let idents = idents.to_vec();
        Box::pin(async move {
            let admissions: Vec<TableAdmission> = stream::iter(idents)
                .map(|ident| async move {
                    let admission = async {
                        let table = self.get_table(&ident).await?;
                        self.admit(ident.clone(), table).await
                    };
                    admission
                        .await
                        .map_err(|error| ListingError::Table { ident, error })
                })
                .buffered(self.metadata_read_concurrency.get())
                .try_collect()
                .await?;
            Ok(admissions.into_iter().collect())
        })
    }
}

/// Split at the first dot: a Glue identifier is `database.table`, and a database name holds no dot.
pub fn parse_glue_table_ident(table_identifier: &str) -> Result<CatalogTableIdent, UdfError> {
    match table_identifier.split_once('.') {
        Some((database, name)) if !database.trim().is_empty() && !name.trim().is_empty() => {
            Ok(CatalogTableIdent {
                namespace: vec![database.to_string()],
                name: name.to_string(),
            })
        }
        _ => Err(UdfError::User(format!(
            "pushdown: the recorded catalog identifier '{table_identifier}' names no Glue table \
             — a Glue table is addressed as 'database.table'; drop and recreate the virtual \
             schema"
        ))),
    }
}

fn glue_database(namespace: &[String]) -> Result<&str, UdfError> {
    match namespace {
        [database] if !database.is_empty() => Ok(database),
        _ => Err(UdfError::User(format!(
            "a Glue NAMESPACE names exactly one database, but '{}' does not",
            namespace.join(".")
        ))),
    }
}

/// AWS Glue API, `GetColumnStatisticsForTable` `ColumnNames`: at most 100 names per call.
const MAX_STATISTICS_COLUMNS: usize = 100;

/// Boolean and binary statistics hold no distinct count.
fn distinct_count(data: &ColumnStatisticsData) -> Option<u64> {
    let count = data
        .long_column_statistics_data()
        .map(|d| d.number_of_distinct_values())
        .or_else(|| {
            data.double_column_statistics_data()
                .map(|d| d.number_of_distinct_values())
        })
        .or_else(|| {
            data.decimal_column_statistics_data()
                .map(|d| d.number_of_distinct_values())
        })
        .or_else(|| {
            data.string_column_statistics_data()
                .map(|d| d.number_of_distinct_values())
        })
        .or_else(|| {
            data.date_column_statistics_data()
                .map(|d| d.number_of_distinct_values())
        })?;
    u64::try_from(count).ok()
}

fn table_subject(ident: &CatalogTableIdent) -> String {
    format!("table '{}'", catalog_identifier_string(ident))
}

fn route_of(table: &Table) -> Route {
    route(
        table.table_type(),
        table.parameters().unwrap_or(&Default::default()),
        table
            .storage_descriptor()
            .and_then(|descriptor| descriptor.input_format()),
    )
}

fn planned_table(
    ident: CatalogTableIdent,
    table: &Table,
    route: Route,
) -> Result<CatalogTable, UdfError> {
    let descriptor = table.storage_descriptor();
    let (format, metadata_location, columns, partition_keys): (_, _, &[Column], &[Column]) =
        match route {
            Route::Iceberg { metadata_location } => {
                (TableFormat::Iceberg, Some(metadata_location), &[], &[])
            }
            Route::Parquet => (
                TableFormat::Parquet,
                None,
                descriptor.map_or(&[], |descriptor| descriptor.columns()),
                table.partition_keys(),
            ),
            Route::Skip(detail) => {
                return Err(UdfError::User(format!(
                    "Glue table '{}' cannot be planned: {detail}",
                    catalog_identifier_string(&ident)
                )));
            }
        };
    // An Iceberg table's comment is its metadata's `comment` property, never the Glue description.
    let comment = matches!(format, TableFormat::Parquet)
        .then(|| table.description().map(str::to_string))
        .flatten();
    Ok(CatalogTable {
        ident,
        storage_location: descriptor
            .and_then(|descriptor| descriptor.location())
            .filter(|location| !location.is_empty())
            .map(|location| trim_location(location).to_string()),
        format,
        vended_credential_key: None,
        partition_columns: partition_keys
            .iter()
            .map(|key| key.name().to_string())
            .collect(),
        columns: columns
            .iter()
            .chain(partition_keys)
            .map(|column| CatalogColumn {
                comment: column.comment().map(str::to_string),
                ..CatalogColumn::new(
                    column.name(),
                    ColumnSourceType::Glue {
                        hive_type: column.r#type().unwrap_or_default().to_string(),
                    },
                )
            })
            .collect(),
        metadata_location,
        properties: BTreeMap::new(),
        comment,
    })
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
