//! The Trino and OPA services of the Lakekeeper stack: readiness waits, and a statement client
//! that runs a query as a Keycloak principal and returns its differential outcome.
//! Helpers panic, never skip, and never put a secret or token in a panic message.
#![cfg(feature = "lakekeeper-e2e")]

use std::time::Duration;

use serde_json::Value;

use super::differential::{Column, Outcome};
use super::lakekeeper::http_client;
use super::lakekeeper_authz::Principal;
use super::stack::{env_or, wait_for_url};

/// Trino's coordinator needs a while to load its catalog after the container starts.
const READINESS_TIMEOUT: Duration = Duration::from_secs(120);
/// The `errorName` of the error Trino answers when OPA denies an access.
const ACCESS_DENIED: &str = "PERMISSION_DENIED";

pub fn trino_url() -> String {
    format!("http://localhost:{}", env_or("LH_TRINO_PORT", "28090"))
}

pub fn opa_url() -> String {
    format!("http://localhost:{}", env_or("LH_OPA_PORT", "28191"))
}

pub fn wait_for_trino() {
    wait_for("Trino", &format!("{}/v1/info", trino_url()));
}

pub fn wait_for_opa() {
    wait_for("OPA", &format!("{}/health", opa_url()));
}

fn wait_for(service: &str, url: &str) {
    if std::panic::catch_unwind(|| wait_for_url(url, READINESS_TIMEOUT)).is_err() {
        panic!("{service} at {url} is unavailable; start it with `make lakekeeper-up`");
    }
}

/// Runs `sql` as `principal` and follows `nextUri` until the result completes. An OPA denial
/// is a refusal; any other Trino error panics, naming the query and the error name.
pub fn query(principal: &Principal, sql: &str) -> Outcome {
    let token = principal.token();
    let mut page = send(
        http_client()
            .post(format!("{}/v1/statement", trino_url()))
            .body(sql.to_string()),
        &token,
        sql,
    );
    let mut columns = None;
    let mut rows = vec![];
    loop {
        if let Some(error) = page.get("error") {
            let name = error["errorName"].as_str().unwrap_or_default();
            assert_eq!(
                name, ACCESS_DENIED,
                "Trino failed `{sql}` with {name}: {}",
                error["message"]
            );
            return Outcome::Refused(error["message"].as_str().unwrap_or_default().to_string());
        }
        if columns.is_none() {
            columns = page["columns"]
                .as_array()
                .map(|c| c.iter().map(column).collect());
        }
        rows.extend(page["data"].as_array().into_iter().flatten().map(|row| {
            row.as_array()
                .unwrap_or_else(|| panic!("Trino row of `{sql}` is not an array: {row}"))
                .clone()
        }));
        let Some(next) = page["nextUri"].as_str() else {
            break;
        };
        // Trino derives the scheme from X-Forwarded-Proto, but serves plain HTTP.
        let next = next.replacen("https://", "http://", 1);
        page = send(http_client().get(next), &token, sql);
    }
    Outcome::Allowed {
        columns: columns.unwrap_or_else(|| panic!("Trino answered no columns for `{sql}`")),
        rows,
    }
}

fn column(column: &Value) -> Column {
    Column {
        name: column["name"].as_str().unwrap_or_default().to_string(),
        type_name: column["type"].as_str().unwrap_or_default().to_string(),
    }
}

/// Trino accepts a bearer token only over a secure connection, which the forwarded proto claims.
fn send(request: reqwest::blocking::RequestBuilder, token: &str, sql: &str) -> Value {
    let response = request
        .bearer_auth(token)
        .header("X-Forwarded-Proto", "https")
        .send()
        .unwrap_or_else(|e| panic!("Trino request for `{sql}` failed to send: {e}"));
    let status = response.status();
    assert!(
        status.is_success(),
        "Trino answered {status} for `{sql}` at {}",
        trino_url()
    );
    response
        .json()
        .unwrap_or_else(|e| panic!("Trino answer for `{sql}` is not JSON: {e}"))
}
