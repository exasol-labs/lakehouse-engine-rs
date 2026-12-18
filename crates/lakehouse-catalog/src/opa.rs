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

/// Runs without a request. The error omits the value, because a malformed one may hold a password.
pub fn check_opa_policy_uri(policy_uri: &str) -> Result<(), UdfError> {
    let usable = url::Url::parse(policy_uri).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
    });
    if usable {
        return Ok(());
    }
    Err(UdfError::User(
        "field 'opa_policy_uri' must be an absolute http or https URL without user information, \
         such as https://opa.internal:8181/v1/data/trino/allow"
            .to_string(),
    ))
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
    let decide = |input| decision(session, check.policy_uri, input, creds);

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

async fn decision(
    session: &CatalogSession,
    policy_uri: &str,
    input: Value,
    creds: &ConnectionCreds,
) -> Result<bool, UdfError> {
    let answer = authed_post_json(session.http(), policy_uri, &input, session.auth(), creds)
        .await
        .map_err(|error| {
            UdfError::User(format!(
                "the OPA request to opa_policy_uri '{policy_uri}' could not be completed: {error}"
            ))
        })?;
    let failed = |status: u16, reason: &str, body: &str| {
        UdfError::User(format!(
            "OPA at opa_policy_uri '{policy_uri}' answered HTTP {status}{reason}: {body}"
        ))
    };
    match answer {
        PostAnswer::Accepted {
            status,
            body,
            bearer,
        } => read_decision(&body).map_err(|defect| {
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
    let (namespace, name) = parse_table_ident(table.table)?;
    let columns: Vec<String> = table.columns.iter().map(|c| trino_name(c)).collect();
    Ok(input(
        check,
        "SelectFromColumns",
        json!({"table": {
            "catalogName": check.trino_catalog,
            "schemaName": trino_name(&namespace.inner().join(".")),
            "tableName": trino_name(&name),
            "columns": columns,
        }}),
    ))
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

#[cfg(test)]
#[path = "opa_tests.rs"]
mod tests;
