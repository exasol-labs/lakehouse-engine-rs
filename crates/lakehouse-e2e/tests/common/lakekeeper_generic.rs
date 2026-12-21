//! Lakekeeper generic-table fixtures: namespaces and generic tables registered through
//! Lakekeeper's own API, with their files uploaded under the base location Lakekeeper assigns.
//! The vendored Delta tables are copied, never mutated (`specs/testing.md` § Fixtures).

use super::e2e_harness::split_s3_bucket_and_key;
use super::exasol_ws::ExaConn;
use super::lakekeeper::{
    catalog_uri_host, http_client, keycloak_client_credentials_token, warehouse_prefix,
};
use super::raw_parquet::{encode_parquet, put_fixture_object};
use super::stack::{local_stack_connection_password, seaweedfs_url};
use arrow::record_batch::RecordBatch;
use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, SignableBody, SignableRequest, SigningParams, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;
use bytes::Bytes;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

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

/// The generic table's load as a reader sees it, with the credential Lakekeeper vends for it.
pub fn load_generic_table_vended(warehouse: &str, namespace: &[&str], name: &str) -> Value {
    let url = format!("{}/{name}", generic_tables_url(warehouse, namespace));
    http_client()
        .get(&url)
        .bearer_auth(keycloak_client_credentials_token())
        .header("X-Iceberg-Access-Delegation", "vended-credentials")
        .send()
        .and_then(|resp| resp.error_for_status())
        .and_then(|resp| resp.json())
        .unwrap_or_else(|e| panic!("GET {url}: {e}"))
}

/// Writes the zero-length object `<base_location>/<directory>`, whose key ends in `/`. An
/// object-store path drops that `/`, so the PUT is signed here.
pub fn put_directory_marker(base_location: &str, directory: &str) {
    assert!(
        directory.ends_with('/'),
        "a directory marker key ends in '/'"
    );
    let uri = format!("{base_location}/{directory}");
    let (bucket, key) = split_s3_bucket_and_key(&uri);
    let creds = local_stack_connection_password();
    let identity: Identity =
        Credentials::new(&creds.access_key, &creds.secret_key, None, None, "e2e").into();
    let mut settings = SigningSettings::default();
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    let params: SigningParams<'_> = v4::SigningParams::builder()
        .identity(&identity)
        .region(&creds.region)
        .name("s3")
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .expect("every SigV4 signing parameter is set")
        .into();
    let url = format!("{}/{bucket}/{key}", seaweedfs_url());
    let parsed = reqwest::Url::parse(&url).unwrap_or_else(|e| panic!("parse {url}: {e}"));
    let host = format!(
        "{}:{}",
        parsed.host_str().unwrap_or_default(),
        parsed.port_or_known_default().unwrap_or(80)
    );
    let signable = SignableRequest::new(
        "PUT",
        &url,
        std::iter::once(("host", host.as_str())),
        SignableBody::Bytes(&[]),
    )
    .expect("a PUT with ASCII headers is signable");
    let (instructions, _) = sign(signable, &params)
        .expect("SigV4 signing of the marker PUT")
        .into_parts();
    let mut request = http_client().put(&url).body(Vec::new());
    for (name, value) in instructions.headers() {
        request = request.header(name, value);
    }
    let resp = request.send().unwrap_or_else(|e| panic!("PUT {url}: {e}"));
    let status = resp.status();
    assert!(
        status.is_success(),
        "PUT of the directory marker {uri} returned {status}: {}",
        resp.text().unwrap_or_default()
    );
}

/// Python UDFs `FETCH_SIZE` and `FETCH_TEXT` in `schema` that fetch a URL from the cluster: its
/// byte count, and its body as text.
pub fn create_url_fetch_udfs(conn: &mut ExaConn, schema: &str) {
    conn.execute(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"));
    for (name, returns, body) in [
        ("FETCH_SIZE", "DECIMAL(18,0)", "len(data)"),
        ("FETCH_TEXT", "VARCHAR(2000000)", "data.decode('utf-8')"),
    ] {
        conn.execute(&format!(
            "CREATE OR REPLACE PYTHON3 SCALAR SCRIPT {schema}.{name}(url VARCHAR(2000000)) \
             RETURNS {returns} AS\n\
             import urllib.request\n\
             def run(ctx):\n    \
                 with urllib.request.urlopen(ctx.url, timeout=60) as response:\n        \
                     data = response.read()\n    \
                 return {body}\n/"
        ));
    }
}
