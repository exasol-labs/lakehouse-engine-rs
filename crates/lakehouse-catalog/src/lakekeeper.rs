//! Lakekeeper management calls are free functions, not `CatalogSession` methods, so a
//! Lakekeeper-only concern stays off the session that every Iceberg REST catalog shares.

use crate::iceberg_io::{PostAnswer, authed_get_json, authed_post_json, quote_catalog_body};
use crate::namespace::{list_pages, list_tables, parse_table_ident, walk_namespaces};
use crate::redaction::redact_credentials;
use crate::storage::StaticStoreAddress;
use crate::vended::resolve_vended_storage_in;
use crate::{CatalogSession, CatalogTableIdent, ConnectionCreds, StorageBackend};
use exasol_udf_sdk::error::UdfError;
use iceberg::NamespaceIdent;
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

/// One dotted table identifier to check, with the kind of object Lakekeeper authorizes it as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckedTable<'a> {
    Iceberg(&'a str),
    Generic(&'a str),
}

impl<'a> CheckedTable<'a> {
    pub fn name(&self) -> &'a str {
        match self {
            Self::Iceberg(name) | Self::Generic(name) => name,
        }
    }
}

/// Whether the principal can read the table; a missing table is `allowed: false` too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableReadDecision {
    pub table: String,
    pub allowed: bool,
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
    tables: &[CheckedTable<'_>],
    creds: &ConnectionCreds,
) -> Result<Vec<TableReadDecision>, UdfError> {
    let distinct = distinct_in_first_seen_order(tables);
    if distinct.is_empty() {
        return Ok(Vec::new());
    }
    let url = format!(
        "{}{BATCH_CHECK_PATH}",
        lakekeeper_management_url(session.catalog_uri())?
    );
    let request = build_batch_check(principal, &distinct, session.prefix())?;

    let answer = authed_post_json(session.http(), &url, &request, session.auth(), creds)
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
        } => read_decisions(&distinct, &body).ok_or_else(|| {
            let shown = quote_catalog_body(&body, creds, bearer.as_deref());
            UdfError::User(format!(
                "the Lakekeeper batch-check at {url} answered HTTP {status} with a body that \
                     is not a batch-check answer for its {} checks: {shown}. {NEEDS_LAKEKEEPER}",
                distinct.len()
            ))
        }),
        PostAnswer::Refused { status, body } => Err(refusal(&url, status, &body)),
    }
}

fn distinct_in_first_seen_order<'a>(tables: &[CheckedTable<'a>]) -> Vec<CheckedTable<'a>> {
    let mut seen = HashSet::new();
    tables
        .iter()
        .copied()
        .filter(|table| seen.insert(*table))
        .collect()
}

fn refusal(url: &str, status: u16, redacted_body: &str) -> UdfError {
    let advice = if status == reqwest::StatusCode::FORBIDDEN.as_u16()
        && names_cannot_inspect(redacted_body)
    {
        "The CONNECTION's identity needs a Lakekeeper grant that includes \
         can_read_assignments on the checked tables, such as manage_grants on the warehouse or \
         the namespace."
    } else {
        NEEDS_LAKEKEEPER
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
    checks: Vec<TableCheck<'a>>,
    #[serde(rename = "error-on-not-found")]
    error_on_not_found: bool,
}

#[derive(Serialize)]
struct TableCheck<'a> {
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
    tables: &[CheckedTable<'_>],
    warehouse_id: &'a str,
) -> Result<BatchCheckRequest<'a>, UdfError> {
    let checks = tables
        .iter()
        .enumerate()
        .map(|(index, checked)| {
            let (namespace, table) = parse_table_ident(checked.name())?;
            let target = TableOperation {
                warehouse_id,
                namespace: namespace.inner(),
                table,
                action: Action {
                    action: "read_data",
                },
            };
            Ok(TableCheck {
                id: check_id(index),
                identity: Identity { user: principal },
                operation: match checked {
                    CheckedTable::Iceberg(_) => Operation::Table(target),
                    CheckedTable::Generic(_) => Operation::GenericTable(target),
                },
            })
        })
        .collect::<Result<Vec<_>, UdfError>>()?;
    Ok(BatchCheckRequest {
        checks,
        error_on_not_found: false,
    })
}

/// A body is a batch-check answer only when its `results` hold exactly one boolean `allowed`
/// for each check id. Anything else is `None`, never a partial answer.
fn read_decisions(distinct: &[CheckedTable<'_>], body: &str) -> Option<Vec<TableReadDecision>> {
    let answer: BatchCheckAnswer = serde_json::from_str(body).ok()?;
    let mut allowed_by_id = HashMap::with_capacity(answer.results.len());
    for result in answer.results {
        if allowed_by_id.insert(result.id, result.allowed).is_some() {
            return None;
        }
    }
    if allowed_by_id.len() != distinct.len() {
        return None;
    }
    distinct
        .iter()
        .enumerate()
        .map(|(index, table)| {
            Some(TableReadDecision {
                table: table.name().to_string(),
                allowed: *allowed_by_id.get(&check_id(index))?,
            })
        })
        .collect()
}

const GENERIC_TABLES_API: &str =
    "The LAKEKEEPER catalog kind needs a Lakekeeper catalog that serves the generic-table API.";

/// One generic table a listing names. `format` is absent when Lakekeeper reports none.
#[derive(Debug, Clone, PartialEq)]
pub struct GenericTableIdent {
    pub ident: CatalogTableIdent,
    pub format: Option<String>,
}

/// The Iceberg and generic tables of a namespace and its descendants, from one namespace walk.
#[derive(Debug, Clone, PartialEq)]
pub struct LakekeeperListing {
    pub iceberg: Vec<CatalogTableIdent>,
    pub generic: Vec<GenericTableIdent>,
}

/// A generic table's load answer. It carries vended credentials, so `Debug` shows none.
pub struct LoadedGenericTable {
    pub format: String,
    pub base_location: String,
    pub doc: Option<String>,
    config: HashMap<String, String>,
    storage_credentials: Option<Vec<StorageCredential>>,
}

impl std::fmt::Debug for LoadedGenericTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedGenericTable")
            .field("format", &self.format)
            .field("base_location", &self.base_location)
            .finish_non_exhaustive()
    }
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
            &self.config,
            self.storage_credentials.as_deref(),
            &self.base_location,
            allow_http,
            address,
        )
    }
}

/// A 404 and a 403 are their own outcomes, because the listing skips such a table instead of
/// failing; `Denied` carries the redacted refusal.
#[derive(Debug)]
pub enum GenericTableLoad {
    Loaded(LoadedGenericTable),
    NotFound,
    Denied(String),
}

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

#[derive(Deserialize)]
struct LoadGenericTableAnswer {
    table: GenericTableData,
    config: Option<HashMap<String, String>>,
    #[serde(rename = "storage-credentials")]
    storage_credentials: Option<Vec<StorageCredential>>,
}

#[derive(Deserialize)]
struct GenericTableData {
    format: String,
    #[serde(rename = "base-location")]
    base_location: String,
    doc: Option<String>,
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
            Ok(vec![(iceberg, generic)])
        },
    )
    .await?;
    let mut listing = LakekeeperListing {
        iceberg: Vec::new(),
        generic: Vec::new(),
    };
    for (iceberg, generic) in listed {
        listing
            .iceberg
            .extend(iceberg.iter().map(|ident| CatalogTableIdent {
                namespace: ident.namespace.as_ref().to_vec(),
                name: ident.name.clone(),
            }));
        listing.generic.extend(generic);
    }
    Ok(listing)
}

async fn list_generic_tables(
    session: &CatalogSession,
    ns: &NamespaceIdent,
    creds: &ConnectionCreds,
) -> Result<Vec<GenericTableIdent>, UdfError> {
    let url = generic_tables_url(session, ns, None)?;
    list_pages(session, &url, &[], creds, |page: ListGenericTablesAnswer| {
        let idents = page
            .identifiers
            .into_iter()
            .map(|listed| GenericTableIdent {
                ident: CatalogTableIdent {
                    namespace: listed.namespace,
                    name: listed.name,
                },
                format: listed.format,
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

/// Loads one generic table with `X-Iceberg-Access-Delegation: vended-credentials`.
pub async fn load_generic_table(
    session: &CatalogSession,
    ident: &CatalogTableIdent,
    creds: &ConnectionCreds,
) -> Result<GenericTableLoad, UdfError> {
    let ns = NamespaceIdent::from_vec(ident.namespace.clone()).map_err(|error| {
        UdfError::User(format!(
            "generic table '{}' has an invalid namespace: {error}",
            ident.name
        ))
    })?;
    let url = generic_tables_url(session, &ns, Some(&ident.name))?;
    let named = format!("{}.{}", ident.namespace.join("."), ident.name);
    match authed_get_json::<LoadGenericTableAnswer>(
        session.http(),
        &url,
        session.auth(),
        true,
        creds,
    )
    .await
    {
        Ok(answer) => Ok(GenericTableLoad::Loaded(LoadedGenericTable {
            format: answer.table.format,
            base_location: answer.table.base_location,
            doc: answer.table.doc,
            config: answer.config.unwrap_or_default(),
            storage_credentials: answer.storage_credentials,
        })),
        Err(error) if error.is_not_found() => Ok(GenericTableLoad::NotFound),
        Err(error) if error.is_forbidden() => Ok(GenericTableLoad::Denied(format!(
            "failed to load generic table '{named}': {error}"
        ))),
        Err(error) => Err(UdfError::User(format!(
            "failed to load generic table '{named}': {error}"
        ))),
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
        Some(name) => {
            let segment: String = url::form_urlencoded::byte_serialize(name.as_bytes())
                .collect::<String>()
                .replace('+', "%20");
            format!("{tables}/{segment}")
        }
        None => tables,
    })
}

#[cfg(test)]
#[path = "lakekeeper_tests.rs"]
mod tests;
