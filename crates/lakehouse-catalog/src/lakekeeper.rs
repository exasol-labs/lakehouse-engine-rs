//! Lakekeeper management calls are free functions, not `CatalogSession` methods, so a
//! Lakekeeper-only concern stays off the session that every Iceberg REST catalog shares.

use crate::iceberg_io::{PostAnswer, authed_get_json, authed_post_json, quote_catalog_body};
use crate::namespace::{list_pages, list_tables, parse_table_ident, walk_namespaces};
use crate::redaction::redact_credentials;
use crate::session::path_segment;
use crate::storage::StaticStoreAddress;
use crate::vended::resolve_vended_storage_in;
use crate::{CatalogSession, CatalogTableIdent, ConnectionCreds, StorageBackend};
use exasol_udf_sdk::error::UdfError;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_catalog_rest::StorageCredential;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;

const CATALOG_SEGMENT: &str = "/catalog";
const MANAGEMENT_SEGMENT: &str = "/management";
const LAKEKEEPER_SEGMENT: &str = "/lakekeeper";
const BATCH_CHECK_PATH: &str = "/v1/action/batch-check";
const READ_CHECK_ID: &str = "read-data";
const CANNOT_INSPECT_ERROR_TYPE: &str = "CannotInspectPermissions";
const NEEDS_LAKEKEEPER: &str = "The catalog must be a Lakekeeper server.";

/// A table's dotted catalog identifier, whether Lakekeeper catalogs it as a generic table, and
/// whether its note declares it as a file table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableIdentifier {
    pub name: String,
    pub generic: bool,
    pub file_table: bool,
}

impl TableIdentifier {
    pub fn iceberg(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            generic: false,
            file_table: false,
        }
    }
}

/// Whether the principal can read the table; a missing table is `allowed: false` too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableReadDecision {
    pub table: String,
    pub allowed: bool,
}

/// The one right an export's target needs, as the Lakekeeper action that grants it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportRight<'a> {
    /// `commit` on an existing table.
    Commit(&'a TableIdent),
    /// `create_table` on an existing namespace.
    CreateTable(&'a NamespaceIdent),
    /// `create_namespace` on an existing namespace, or on the warehouse.
    CreateNamespace(Option<&'a NamespaceIdent>),
}

impl ExportRight<'_> {
    pub fn action(&self) -> &'static str {
        match self {
            Self::Commit(_) => "commit",
            Self::CreateTable(_) => "create_table",
            Self::CreateNamespace(_) => "create_namespace",
        }
    }

    /// The object the right is on, for an error; `warehouse` is the CONNECTION's warehouse name.
    pub fn object(&self, warehouse: &str) -> String {
        match self {
            Self::Commit(table) => format!("table '{table}'"),
            Self::CreateTable(namespace) | Self::CreateNamespace(Some(namespace)) => {
                format!("namespace '{}'", namespace.join("."))
            }
            Self::CreateNamespace(None) => format!("warehouse '{warehouse}'"),
        }
    }
}

/// Swaps `/catalog` for `/management` under one base, so a bearer token goes only to the catalog's
/// origin. A path-rewriting gateway is rejected: no config value names the management API.
pub fn lakekeeper_management_url(catalog_uri: &str) -> Result<String, UdfError> {
    beside_catalog(catalog_uri, MANAGEMENT_SEGMENT).ok_or_else(|| {
        UdfError::User(format!(
            "the Lakekeeper permission check needs a catalog URI ending in '{CATALOG_SEGMENT}', \
             got '{catalog_uri}'"
        ))
    })
}

/// The base of Lakekeeper's own data-plane API (`/lakekeeper/v1/...`), beside the catalog under
/// the rule of [`lakekeeper_management_url`].
pub fn lakekeeper_api_url(catalog_uri: &str) -> Result<String, UdfError> {
    beside_catalog(catalog_uri, LAKEKEEPER_SEGMENT).ok_or_else(|| {
        UdfError::User(format!(
            "the LAKEKEEPER catalog kind needs a catalog URI ending in '{CATALOG_SEGMENT}', \
             got '{catalog_uri}'"
        ))
    })
}

fn beside_catalog(catalog_uri: &str, segment: &str) -> Option<String> {
    let trimmed = catalog_uri.strip_suffix('/').unwrap_or(catalog_uri);
    // A fragment is never sent, so `http://h/catalog#/catalog` would hit `/catalog`, not the management route.
    let path_ends_in_catalog = url::Url::parse(trimmed).is_ok_and(|parsed| {
        parsed.path().ends_with(CATALOG_SEGMENT)
            && parsed.query().is_none()
            && parsed.fragment().is_none()
    });
    match trimmed.strip_suffix(CATALOG_SEGMENT) {
        Some(base) if path_ends_in_catalog => Some(format!("{base}{segment}")),
        _ => None,
    }
}

/// One decision per distinct table, in first-seen order; the warehouse is the session's
/// `/v1/config` prefix. A timeout or unreadable answer is an error naming the URL, never an allow.
pub async fn lakekeeper_batch_check(
    session: &CatalogSession,
    principal: &str,
    tables: &[&TableIdentifier],
    creds: &ConnectionCreds,
) -> Result<Vec<TableReadDecision>, UdfError> {
    let distinct = distinct_in_first_seen_order(tables);
    if distinct.is_empty() {
        return Ok(Vec::new());
    }
    let request = build_batch_check(principal, &distinct, session.prefix())?;
    let allowed = answers(
        session,
        &request,
        creds,
        "the checked tables, such as manage_grants on the warehouse or the namespace",
    )
    .await?;
    Ok(distinct
        .iter()
        .zip(allowed)
        .map(|(table, allowed)| TableReadDecision {
            table: table.name.clone(),
            allowed,
        })
        .collect())
}

/// Whether `principal` holds `right`. A missing object is `false` too, and a timeout or unreadable
/// answer is an error naming the URL, never an allow.
pub async fn lakekeeper_allows_export(
    session: &CatalogSession,
    principal: &str,
    right: ExportRight<'_>,
    creds: &ConnectionCreds,
) -> Result<bool, UdfError> {
    let request = build_export_check(principal, right, session.prefix());
    let inspected = format!("{}, such as manage_grants", right.object(&creds.warehouse));
    let allowed = answers(session, &request, creds, &inspected).await?;
    Ok(allowed == [true])
}

/// Lakekeeper's answer to each check of `request`, in request order. `inspected` completes the
/// advice for a caller that may not inspect grants on a checked object.
async fn answers(
    session: &CatalogSession,
    request: &BatchCheckRequest<'_>,
    creds: &ConnectionCreds,
    inspected: &str,
) -> Result<Vec<bool>, UdfError> {
    let url = format!(
        "{}{BATCH_CHECK_PATH}",
        lakekeeper_management_url(session.catalog_uri())?
    );
    let answer = authed_post_json(session.http(), &url, request, session.auth(), creds)
        .await
        .map_err(|error| {
            UdfError::User(format!(
                "the Lakekeeper batch-check at {url} could not be completed: {error}. \
                 {NEEDS_LAKEKEEPER}"
            ))
        })?;

    match answer {
        PostAnswer::Accepted {
            status,
            body,
            bearer,
        } => read_answers(request, &body).ok_or_else(|| {
            let shown = quote_catalog_body(&body, creds, bearer.as_deref());
            UdfError::User(format!(
                "the Lakekeeper batch-check at {url} answered HTTP {status} with a body that \
                     is not a batch-check answer for its {} checks: {shown}. {NEEDS_LAKEKEEPER}",
                request.checks.len()
            ))
        }),
        PostAnswer::Refused { status, body } => Err(refusal(&url, status, &body, inspected)),
    }
}

fn distinct_in_first_seen_order<'a>(tables: &[&'a TableIdentifier]) -> Vec<&'a TableIdentifier> {
    let mut seen = HashSet::new();
    tables
        .iter()
        .copied()
        .filter(|table| seen.insert(*table))
        .collect()
}

fn refusal(url: &str, status: u16, redacted_body: &str, inspected: &str) -> UdfError {
    let advice = if status == reqwest::StatusCode::FORBIDDEN.as_u16()
        && names_cannot_inspect(redacted_body)
    {
        format!(
            "The CONNECTION's identity needs a Lakekeeper grant that includes \
             can_read_assignments on {inspected}."
        )
    } else {
        NEEDS_LAKEKEEPER.to_string()
    };
    UdfError::User(format!(
        "the Lakekeeper batch-check at {url} answered HTTP {status}: {redacted_body}. {advice}"
    ))
}

fn names_cannot_inspect(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|json| json["error"]["type"].as_str().map(str::to_owned))
        .is_some_and(|error_type| error_type == CANNOT_INSPECT_ERROR_TYPE)
}

fn check_id(index: usize) -> String {
    if index == 0 {
        READ_CHECK_ID.to_string()
    } else {
        format!("{READ_CHECK_ID}-{index}")
    }
}

#[derive(Serialize)]
struct BatchCheckRequest<'a> {
    checks: Vec<Check<'a>>,
    #[serde(rename = "error-on-not-found")]
    error_on_not_found: bool,
}

#[derive(Serialize)]
struct Check<'a> {
    id: String,
    identity: Identity<'a>,
    operation: Operation<'a>,
}

#[derive(Serialize)]
struct Identity<'a> {
    user: &'a str,
}

/// Lakekeeper's `generic-table` check carries the same fields as its `table` check.
#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
enum Operation<'a> {
    Table(TableOperation<'a>),
    GenericTable(TableOperation<'a>),
    Namespace(NamespaceOperation<'a>),
    Warehouse(WarehouseOperation<'a>),
}

#[derive(Serialize)]
struct TableOperation<'a> {
    #[serde(rename = "warehouse-id")]
    warehouse_id: &'a str,
    namespace: Vec<String>,
    table: String,
    action: Action,
}

#[derive(Serialize)]
struct NamespaceOperation<'a> {
    #[serde(rename = "warehouse-id")]
    warehouse_id: &'a str,
    namespace: &'a NamespaceIdent,
    action: Action,
}

#[derive(Serialize)]
struct WarehouseOperation<'a> {
    #[serde(rename = "warehouse-id")]
    warehouse_id: &'a str,
    action: Action,
}

#[derive(Serialize)]
struct Action {
    action: &'static str,
}

#[derive(Deserialize)]
struct BatchCheckAnswer {
    results: Vec<CheckResult>,
}

#[derive(Deserialize)]
struct CheckResult {
    id: String,
    allowed: bool,
}

fn build_batch_check<'a>(
    principal: &'a str,
    tables: &[&TableIdentifier],
    warehouse_id: &'a str,
) -> Result<BatchCheckRequest<'a>, UdfError> {
    let checks = tables
        .iter()
        .enumerate()
        .map(|(index, checked)| {
            let (namespace, table) = parse_table_ident(&checked.name)?;
            let target = TableOperation {
                warehouse_id,
                namespace: namespace.inner(),
                table,
                action: Action {
                    action: "read_data",
                },
            };
            Ok(Check {
                id: check_id(index),
                identity: Identity { user: principal },
                operation: if checked.generic {
                    Operation::GenericTable(target)
                } else {
                    Operation::Table(target)
                },
            })
        })
        .collect::<Result<Vec<_>, UdfError>>()?;
    Ok(BatchCheckRequest {
        checks,
        error_on_not_found: false,
    })
}

fn build_export_check<'a>(
    principal: &'a str,
    right: ExportRight<'a>,
    warehouse_id: &'a str,
) -> BatchCheckRequest<'a> {
    let action = Action {
        action: right.action(),
    };
    let operation = match right {
        ExportRight::Commit(table) => Operation::Table(TableOperation {
            warehouse_id,
            namespace: table.namespace.clone().inner(),
            table: table.name.clone(),
            action,
        }),
        ExportRight::CreateTable(namespace) | ExportRight::CreateNamespace(Some(namespace)) => {
            Operation::Namespace(NamespaceOperation {
                warehouse_id,
                namespace,
                action,
            })
        }
        ExportRight::CreateNamespace(None) => Operation::Warehouse(WarehouseOperation {
            warehouse_id,
            action,
        }),
    };
    BatchCheckRequest {
        checks: vec![Check {
            id: right.action().to_string(),
            identity: Identity { user: principal },
            operation,
        }],
        error_on_not_found: false,
    }
}

/// A body is a batch-check answer only when its `results` hold exactly one boolean `allowed`
/// for each check id. Anything else is `None`, never a partial answer.
fn read_answers(request: &BatchCheckRequest<'_>, body: &str) -> Option<Vec<bool>> {
    let answer: BatchCheckAnswer = serde_json::from_str(body).ok()?;
    let mut allowed_by_id = HashMap::with_capacity(answer.results.len());
    for result in answer.results {
        if allowed_by_id.insert(result.id, result.allowed).is_some() {
            return None;
        }
    }
    if allowed_by_id.len() != request.checks.len() {
        return None;
    }
    request
        .checks
        .iter()
        .map(|check| allowed_by_id.get(&check.id).copied())
        .collect()
}

const GENERIC_TABLES_API: &str =
    "The LAKEKEEPER catalog kind needs a Lakekeeper catalog that serves the generic-table API.";

/// The Iceberg tables and the generic tables of a namespace and its descendants, each generic
/// table with the format Lakekeeper reports, if any.
pub type LakekeeperListing = (
    Vec<CatalogTableIdent>,
    Vec<(CatalogTableIdent, Option<String>)>,
);

#[derive(Deserialize)]
struct ListGenericTablesAnswer {
    identifiers: Vec<GenericTableIdentifier>,
    #[serde(rename = "next-page-token")]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct GenericTableIdentifier {
    namespace: Vec<String>,
    name: String,
    format: Option<String>,
}

/// A generic table's load answer. It carries vended credentials, so it has no `Debug`.
#[derive(Deserialize)]
pub struct LoadedGenericTable {
    pub table: GenericTable,
    config: Option<HashMap<String, String>>,
    #[serde(rename = "storage-credentials")]
    storage_credentials: Option<Vec<StorageCredential>>,
}

#[derive(Deserialize)]
pub struct GenericTable {
    pub format: String,
    #[serde(rename = "base-location", default)]
    pub base_location: String,
    pub doc: Option<String>,
}

impl LoadedGenericTable {
    /// The storage the table's vended credential reaches, under the shared vended-storage
    /// policy anchored at `base-location`.
    pub fn vended_storage(
        &self,
        allow_http: bool,
        address: &StaticStoreAddress,
    ) -> Result<StorageBackend, UdfError> {
        resolve_vended_storage_in(
            self.config.as_ref().unwrap_or(&HashMap::new()),
            self.storage_credentials.as_deref(),
            &self.table.base_location,
            allow_http,
            address,
        )
    }
}

/// Lists the Iceberg tables and the generic tables of `configured_ns` and of each descendant
/// namespace in one walk, `concurrency` namespaces at a time.
pub async fn list_lakekeeper_tables(
    session: &CatalogSession,
    configured_ns: &[String],
    creds: &ConnectionCreds,
    concurrency: NonZeroUsize,
) -> Result<LakekeeperListing, UdfError> {
    let listed = walk_namespaces(
        session,
        configured_ns,
        creds,
        concurrency,
        |ns| async move {
            let (iceberg, generic) = futures::try_join!(
                list_tables(session, &ns, creds),
                list_generic_tables(session, &ns, creds)
            )?;
            let iceberg = iceberg.into_iter().map(|ident| CatalogTableIdent {
                namespace: ident.namespace.inner(),
                name: ident.name,
            });
            Ok(vec![(iceberg.collect::<Vec<_>>(), generic)])
        },
    )
    .await?;
    let (iceberg, generic): (Vec<_>, Vec<_>) = listed.into_iter().unzip();
    Ok((iceberg.concat(), generic.concat()))
}

async fn list_generic_tables(
    session: &CatalogSession,
    ns: &NamespaceIdent,
    creds: &ConnectionCreds,
) -> Result<Vec<(CatalogTableIdent, Option<String>)>, UdfError> {
    let url = generic_tables_url(session, ns, None)?;
    list_pages(session, &url, &[], creds, |page: ListGenericTablesAnswer| {
        let idents = page
            .identifiers
            .into_iter()
            .map(|listed| {
                let ident = CatalogTableIdent {
                    namespace: listed.namespace,
                    name: listed.name,
                };
                (ident, listed.format)
            })
            .collect();
        (idents, page.next_page_token)
    })
    .await
    .map_err(|error| {
        UdfError::User(format!(
            "failed to list the generic tables of namespace '{}' at {url}: {}. {GENERIC_TABLES_API}",
            ns.join("."),
            redact_credentials(&error.to_string())
        ))
    })
}

/// Why one generic table alone cannot be read. A refresh drops a stale one from the virtual
/// schema and fails on a refused one, so only a stale one is worth a refresh.
#[derive(Debug, PartialEq, Eq)]
pub enum GenericTableFault {
    /// The table is gone or has a format the adapter cannot read.
    Stale(String),
    /// The table is still there: the CONNECTION, a grant, or its storage location is at fault.
    Refused(String),
}

/// Loads one generic table, with `X-Iceberg-Access-Delegation: vended-credentials` when `creds`
/// vend. A 404 and a 403 are faults of this one table.
pub async fn load_generic_table(
    session: &CatalogSession,
    ident: &CatalogTableIdent,
    creds: &ConnectionCreds,
) -> Result<Result<LoadedGenericTable, GenericTableFault>, UdfError> {
    let named = format!("{}.{}", ident.namespace.join("."), ident.name);
    let failed =
        |error: &dyn std::fmt::Display| format!("failed to load generic table '{named}': {error}");
    let ns = NamespaceIdent::from_vec(ident.namespace.clone())
        .map_err(|error| UdfError::User(failed(&error)))?;
    let url = generic_tables_url(session, &ns, Some(&ident.name))?;
    let vend = creds.use_vended_credentials;
    match authed_get_json(session.http(), &url, session.auth(), vend, creds).await {
        Ok(table) => Ok(Ok(table)),
        Err(error) if error.is_not_found() => Ok(Err(GenericTableFault::Stale(
            "catalog reported it is not a loadable generic table".into(),
        ))),
        Err(error) if error.is_forbidden() => Ok(Err(GenericTableFault::Refused(failed(&error)))),
        Err(error) => Err(UdfError::User(failed(&error))),
    }
}

/// `{prefix}` is the session's `/v1/config` prefix, which a Lakekeeper catalog always answers.
fn generic_tables_url(
    session: &CatalogSession,
    ns: &NamespaceIdent,
    table: Option<&str>,
) -> Result<String, UdfError> {
    let base = lakekeeper_api_url(session.catalog_uri())?;
    let prefix = session.prefix();
    if prefix.is_empty() {
        return Err(UdfError::User(format!(
            "the catalog at '{}' names no warehouse prefix in its /v1/config answer, which a \
             Lakekeeper catalog always does. {GENERIC_TABLES_API}",
            session.catalog_uri()
        )));
    }
    let tables = format!(
        "{base}/v1/{prefix}/namespaces/{}/generic-tables",
        ns.to_url_string()
    );
    Ok(match table {
        Some(name) => format!("{tables}/{}", path_segment(name)),
        None => tables,
    })
}

#[cfg(test)]
#[path = "lakekeeper_tests.rs"]
mod tests;
