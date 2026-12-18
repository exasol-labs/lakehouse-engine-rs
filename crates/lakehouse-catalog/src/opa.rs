//! The authorization input that Trino sends to Open Policy Agent for reading a table, and OPA's
//! answer to it. Only this file knows Trino's operation names and its lower-case names.
//! Free functions, like `lakekeeper.rs`, so the concern stays off the shared `CatalogSession`.

use crate::iceberg_io::{PostAnswer, authed_post_json, quote_catalog_body};
use crate::namespace::parse_table_ident;
use crate::{CatalogSession, ConnectionCreds, TableReadDecision};
use exasol_udf_sdk::error::UdfError;
use futures::future::try_join_all;
use serde_json::{Value, json};
use std::collections::HashSet;

/// Who asks to read, under the names the policy knows, and the address of its decision.
#[derive(Debug, Clone, Copy)]
pub struct OpaReadCheck<'a> {
    pub policy_uri: &'a str,
    pub trino_catalog: &'a str,
    pub trino_user: &'a str,
}

/// A table and the columns a request reads from it, spelled as the source spells them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaTable<'a> {
    pub table: &'a str,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaReadDecisions {
    pub catalog_allowed: bool,
    /// One per distinct table, in first-seen order. A denied catalog denies each.
    pub tables: Vec<TableReadDecision>,
}

/// One element of OPA's answer to `GetRowFilters`: a Trino SQL expression, and the identity
/// Trino would check its columns under, when it names one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaRowFilter {
    pub expression: String,
    pub identity: Option<String>,
}

/// Checks the CONNECTION field `field` without a request. The error omits the value, because a
/// malformed one may hold a password.
pub fn check_opa_uri(field: &str, uri: &str) -> Result<(), UdfError> {
    let usable = url::Url::parse(uri).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
    });
    if usable {
        return Ok(());
    }
    let rule = match field {
        ROW_FILTERS_FIELD => "rowFilters",
        _ => "allow",
    };
    Err(UdfError::User(format!(
        "field '{field}' must be an absolute http or https URL without user information, such \
         as https://opa.internal:8181/v1/data/trino/{rule}"
    )))
}

/// Asks, as Trino does, for the catalog and for the given columns of each distinct table. A request
/// that yields no boolean decision is an error, never an allow.
pub async fn opa_read_decisions(
    session: &CatalogSession,
    check: &OpaReadCheck<'_>,
    tables: &[OpaTable<'_>],
    creds: &ConnectionCreds,
) -> Result<OpaReadDecisions, UdfError> {
    let mut seen = HashSet::new();
    let distinct: Vec<&OpaTable> = tables.iter().filter(|t| seen.insert(t.table)).collect();
    let inputs = distinct
        .iter()
        .map(|table| select_from_columns(check, table))
        .collect::<Result<Vec<_>, UdfError>>()?;
    let decide = |input| {
        ask(
            session,
            POLICY_FIELD,
            check.policy_uri,
            input,
            creds,
            read_decision,
        )
    };

    let (catalog_allowed, allowed) = futures::try_join!(
        decide(access_catalog(check)),
        try_join_all(inputs.into_iter().map(decide))
    )?;
    Ok(OpaReadDecisions {
        catalog_allowed,
        tables: distinct
            .iter()
            .zip(allowed)
            .map(|(table, allowed)| TableReadDecision {
                table: table.table.to_string(),
                allowed: catalog_allowed && allowed,
            })
            .collect(),
    })
}

/// Asks, as Trino does, for the row filters of `table`, which OPA answers at `row_filters_uri`.
/// An absent or null list filters nothing, as Trino reads it.
pub async fn opa_row_filters(
    session: &CatalogSession,
    row_filters_uri: &str,
    check: &OpaReadCheck<'_>,
    table: &str,
    creds: &ConnectionCreds,
) -> Result<Vec<OpaRowFilter>, UdfError> {
    let input = get_row_filters(check, table)?;
    ask(
        session,
        ROW_FILTERS_FIELD,
        row_filters_uri,
        input,
        creds,
        read_row_filters,
    )
    .await
}

const POLICY_FIELD: &str = "opa_policy_uri";
const ROW_FILTERS_FIELD: &str = "opa_row_filters_uri";

/// POSTs `input` to the CONNECTION field `field`'s address and reads the answer with `read`.
async fn ask<T>(
    session: &CatalogSession,
    field: &str,
    uri: &str,
    input: Value,
    creds: &ConnectionCreds,
    read: fn(&str) -> Result<T, &'static str>,
) -> Result<T, UdfError> {
    let answer = authed_post_json(session.http(), uri, &input, session.auth(), creds)
        .await
        .map_err(|error| {
            UdfError::User(format!(
                "the OPA request to {field} '{uri}' could not be completed: {error}"
            ))
        })?;
    let failed = |status: u16, reason: &str, body: &str| {
        UdfError::User(format!(
            "OPA at {field} '{uri}' answered HTTP {status}{reason}: {body}"
        ))
    };
    match answer {
        PostAnswer::Accepted {
            status,
            body,
            bearer,
        } => read(&body).map_err(|defect| {
            let shown = quote_catalog_body(&body, creds, bearer.as_deref());
            failed(status, &format!(" with {defect}"), &shown)
        }),
        PostAnswer::Refused { status, body } => Err(failed(status, "", &body)),
    }
}

fn access_catalog(check: &OpaReadCheck<'_>) -> Value {
    input(
        check,
        "AccessCatalog",
        json!({"catalog": {"name": check.trino_catalog}}),
    )
}

/// A schema, table, or column name as OPA receives it: Trino lower-cases each, and a policy
/// compares them by letter case.
pub fn trino_name(name: &str) -> String {
    name.to_lowercase()
}

fn select_from_columns(check: &OpaReadCheck<'_>, table: &OpaTable<'_>) -> Result<Value, UdfError> {
    let mut resource = table_resource(check, table.table)?;
    let columns: Vec<String> = table.columns.iter().map(|c| trino_name(c)).collect();
    resource.insert("columns".into(), json!(columns));
    Ok(input(
        check,
        "SelectFromColumns",
        json!({ "table": resource }),
    ))
}

/// Trino sends no `columns` with this operation.
fn get_row_filters(check: &OpaReadCheck<'_>, table: &str) -> Result<Value, UdfError> {
    let resource = table_resource(check, table)?;
    Ok(input(check, "GetRowFilters", json!({ "table": resource })))
}

fn table_resource(
    check: &OpaReadCheck<'_>,
    table: &str,
) -> Result<serde_json::Map<String, Value>, UdfError> {
    let (namespace, name) = parse_table_ident(table)?;
    let mut resource = serde_json::Map::new();
    resource.insert("catalogName".into(), json!(check.trino_catalog));
    resource.insert(
        "schemaName".into(),
        json!(trino_name(&namespace.inner().join("."))),
    );
    resource.insert("tableName".into(), json!(trino_name(&name)));
    Ok(resource)
}

fn input(check: &OpaReadCheck<'_>, operation: &str, resource: Value) -> Value {
    json!({"input": {
        "context": {"identity": {"user": check.trino_user, "groups": []}},
        "action": {"operation": operation, "resource": resource},
    }})
}

/// OPA answers HTTP 200 without a `result` when the address names no decision.
fn read_decision(body: &str) -> Result<bool, &'static str> {
    let Ok(Value::Object(answer)) = serde_json::from_str(body) else {
        return Err("a body that is not a JSON object");
    };
    match answer.get("result") {
        Some(Value::Bool(allowed)) => Ok(*allowed),
        Some(_) => Err("a result that is not a JSON boolean"),
        None => Err("no result, so opa_policy_uri names no decision"),
    }
}

/// OPA answers HTTP 200 without a `result` when the address names no decision, and Trino reads
/// that, like `null`, as no row filter.
fn read_row_filters(body: &str) -> Result<Vec<OpaRowFilter>, &'static str> {
    let Ok(Value::Object(answer)) = serde_json::from_str(body) else {
        return Err("a body that is not a JSON object");
    };
    let elements = match answer.get("result") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(elements)) => elements,
        Some(_) => return Err("a result that is neither an array nor null"),
    };
    elements
        .iter()
        .map(|element| {
            let Value::Object(element) = element else {
                return Err("a result element that is not an object");
            };
            let Some(Value::String(expression)) = element.get("expression") else {
                return Err("a result element with no string expression");
            };
            let identity = match element.get("identity") {
                None | Some(Value::Null) => None,
                Some(Value::String(identity)) => Some(identity.clone()),
                Some(_) => {
                    return Err(
                        "a result element with an identity that is neither a string nor null",
                    );
                }
            };
            Ok(OpaRowFilter {
                expression: expression.clone(),
                identity,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "opa_tests.rs"]
mod tests;
