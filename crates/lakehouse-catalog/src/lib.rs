//! Iceberg REST and Unity Catalog access for the lakehouse engine, including AWS STS role assumption.

mod auth;
mod aws_credential;
mod aws_error;
mod catalog_http;
mod client;
mod client_options;
mod creds;
mod error_chain;
mod expiring;
mod glue;
mod iceberg_io;
mod lakekeeper;
mod namespace;
mod object_storage;
mod opa;
mod redaction;
mod session;
mod sigv4;
mod storage;
mod sts;
mod unity;
mod vended;

#[cfg(any(test, feature = "test-support"))]
#[path = "exported_test_support_tests.rs"]
pub mod exported_test_support;
#[cfg(test)]
#[path = "test_support_tests.rs"]
mod test_support;

pub use aws_credential::{AwsCredential, aws_lease};
pub use catalog_http::RepeatSafety;
pub use client::{
    CatalogClient, CatalogColumn, CatalogListing, CatalogPartition, CatalogTable,
    CatalogTableIdent, CatalogTableType, ColumnSourceType, HIVE_DEFAULT_PARTITION,
    IcebergRestCatalogClient, PartitionFormat, SkipReason, SkippedTable, TableAdmission,
    TableFormat, catalog_identifier_string,
};
pub use client_options::{
    SharedHttp, adls_store_builder, caching_client_options, upload_client_options,
};
pub use creds::{CatalogProps, ConnectionCreds, StorageCreds, StorageProps};
pub use error_chain::error_chain;
pub use expiring::{
    AtRenewalPoint, EpochClock, ExpiringCredential, Lease, RenewalPoint, system_clock,
};
pub use glue::{GlueCatalogSession, parse_glue_table_ident};
pub use iceberg_io::read_iceberg_metadata_file;
pub use lakekeeper::{
    GenericTableFault, LakekeeperListing, LakekeeperWrite, LoadedGenericTable, TableIdentifier,
    TableReadDecision, lakekeeper_allows_write, lakekeeper_api_url, lakekeeper_batch_check,
    lakekeeper_management_url, list_lakekeeper_tables, load_generic_table,
};
pub use namespace::parse_table_ident;
pub use object_storage::{StoreFor, object_file_io, root_of};
pub use opa::{
    OPA_POLICY_URI_FIELD, OPA_ROW_FILTERS_URI_FIELD, OpaReadCheck, OpaReadDecisions, OpaRowFilter,
    OpaTable, check_opa_uri, opa_read_decisions, opa_row_filters, trino_name,
};
pub use redaction::{redact_credentials, redact_error_text, redact_secret_values};
pub use session::{
    CatalogResponse, CatalogSendError, CatalogSession, load_table_any_auth, namespace_tables_path,
    table_ident_path,
};
pub use storage::{
    AdlsCred, StaticStoreAddress, StorageBackend, VendedBackendKind, adls_builder,
    classify_vended_scheme, s3_builder, scheme_of, with_bucket_region,
};
pub use sts::{AssumedRole, ResolvedIdentity, resolve_aws_identity};

pub use vended::{VendedAdlsSas, VendedCredentialSet, VendedS3Credentials, resolve_vended_storage};

pub use unity::{
    CatalogCommit, CatalogCommits, TemporaryTableCredentials, UnityCatalogSession,
    resolve_uc_vended_storage,
};
