//! Lakekeeper generic-table fixtures: namespaces and generic tables registered through
//! Lakekeeper's own API, with their files uploaded under the base location Lakekeeper assigns.
//! The vendored Delta tables are copied, never mutated (`specs/testing.md` § Fixtures).

use super::lakekeeper::{
    catalog_uri_host, http_client, keycloak_client_credentials_token, warehouse_prefix,
};
use super::raw_parquet::{encode_parquet, put_fixture_object};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// Creates `namespace` and each of its parents; an existing one counts as created.
pub fn ensure_namespace(warehouse: &str, namespace: &[&str]) {
    let prefix = warehouse_prefix(warehouse);
    let url = format!("{}/v1/{prefix}/namespaces", catalog_uri_host());
    let token = keycloak_client_credentials_token();
    for depth in 1..=namespace.len() {
        let resp = http_client()
            .post(&url)
            .bearer_auth(&token)
            .json(&json!({ "namespace": &namespace[..depth] }))
            .send()
            .unwrap_or_else(|e| panic!("POST {url}: {e}"));
        let status = resp.status();
        assert!(
            status.is_success() || status == reqwest::StatusCode::CONFLICT,
            "create namespace {:?} returned {status}: {}",
            &namespace[..depth],
            resp.text().unwrap_or_default()
        );
    }
}

fn generic_tables_url(warehouse: &str, namespace: &[&str]) -> String {
    format!(
        "{}/v1/{}/namespaces/{}/generic-tables",
        catalog_uri_host().replace("/catalog", "/lakekeeper"),
        warehouse_prefix(warehouse),
        namespace.join("\u{1f}").replace('\u{1f}', "%1F")
    )
}

/// Registers a generic table and returns its base location. Lakekeeper assigns the location
/// inside the warehouse; an existing table is reused with the location it already holds.
pub fn register_generic_table(
    warehouse: &str,
    namespace: &[&str],
    name: &str,
    format: &str,
    doc: Option<&str>,
) -> String {
    register(
        warehouse,
        namespace,
        &json!({ "name": name, "format": format, "doc": doc }),
    )
}

/// [`register_generic_table`] at a base location the caller names.
pub fn register_generic_table_at(
    warehouse: &str,
    namespace: &[&str],
    name: &str,
    format: &str,
    base_location: &str,
) -> String {
    register(
        warehouse,
        namespace,
        &json!({ "name": name, "format": format, "base-location": base_location }),
    )
}

fn register(warehouse: &str, namespace: &[&str], body: &Value) -> String {
    let name = body["name"].as_str().expect("a generic table name");
    let format = body["format"].as_str().expect("a generic table format");
    let url = generic_tables_url(warehouse, namespace);
    let token = keycloak_client_credentials_token();
    let resp = http_client()
        .post(&url)
        .bearer_auth(&token)
        .json(body)
        .send()
        .unwrap_or_else(|e| panic!("POST {url}: {e}"));
    let status = resp.status();
    let answer: Value = if status == reqwest::StatusCode::CONFLICT {
        http_client()
            .get(format!("{url}/{name}"))
            .bearer_auth(&token)
            .send()
            .and_then(|resp| resp.error_for_status())
            .and_then(|resp| resp.json())
            .unwrap_or_else(|e| panic!("GET {url}/{name}: {e}"))
    } else {
        assert!(
            status.is_success(),
            "register generic table {name} returned {status}: {}",
            resp.text().unwrap_or_default()
        );
        resp.json().unwrap_or_else(|e| panic!("{url} answer: {e}"))
    };
    let location = answer["table"]["base-location"]
        .as_str()
        .unwrap_or_else(|| panic!("generic table {name} has no base-location: {answer}"));
    let existing = answer["table"]["format"].as_str().unwrap_or_default();
    assert_eq!(
        existing, format,
        "generic table {name} already exists with another format; drop it first"
    );
    location.trim_end_matches('/').to_string()
}

/// Drops a generic table; an absent one counts as dropped.
pub fn drop_generic_table(warehouse: &str, namespace: &[&str], name: &str) {
    let url = format!("{}/{name}", generic_tables_url(warehouse, namespace));
    let resp = http_client()
        .delete(&url)
        .bearer_auth(keycloak_client_credentials_token())
        .send()
        .unwrap_or_else(|e| panic!("DELETE {url}: {e}"));
    let status = resp.status();
    assert!(
        status.is_success() || status == reqwest::StatusCode::NOT_FOUND,
        "drop generic table {name} returned {status}"
    );
}

fn vendored_fixture(fixture: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/unity/fixtures")
        .join(fixture)
}

/// Copies the vendored Delta table `fixture` under `base_location`, file by file.
pub fn upload_vendored_delta(fixture: &str, base_location: &str) {
    upload_vendored(fixture, base_location, |_| true);
}

/// Uploads only the data files of the vendored Delta fixture, without its log, so they read as
/// a Hive-partitioned Parquet directory.
pub fn upload_vendored_data_files(fixture: &str, base_location: &str) {
    upload_vendored(fixture, base_location, |relative| {
        !relative.starts_with("_delta_log")
    });
}

fn upload_vendored(fixture: &str, base_location: &str, keep: impl Fn(&str) -> bool) {
    let root = vendored_fixture(fixture);
    let mut pending = vec![root.clone()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap_or_else(|e| panic!("{dir:?}: {e}")) {
            let path = entry.expect("a readable fixture entry").path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let relative = path.strip_prefix(&root).unwrap().to_str().unwrap();
            if !keep(relative) {
                continue;
            }
            let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
            put_fixture_object(&format!("{base_location}/{relative}"), Bytes::from(bytes));
        }
    }
}

/// Writes one Parquet file at `relative` under `base_location`.
pub fn write_parquet_under(base_location: &str, relative: &str, batch: &RecordBatch) {
    put_fixture_object(
        &format!("{base_location}/{relative}"),
        encode_parquet(batch),
    );
}

/// Writes an object that is not a Delta log, so a Delta location reads as having no log.
pub fn write_object_under(base_location: &str, relative: &str, bytes: impl Into<Bytes>) {
    put_fixture_object(&format!("{base_location}/{relative}"), bytes.into());
}

/// The text of one file of the vendored Delta table `fixture`.
pub fn vendored_file(fixture: &str, relative: &str) -> String {
    let path = vendored_fixture(fixture).join(relative);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"))
}
