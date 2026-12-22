//! Permission fixture for the Lakekeeper `lakekeeper-e2e` suite: OpenFGA-backed grants for
//! the test principals and for the ids the permission check's `user_mapping` derives,
//! `batch-check` calls, and the fixture normalizer.
//! Helpers panic, never skip, and never put a secret or token in a panic message.
#![cfg(feature = "lakekeeper-e2e")]

use std::collections::BTreeMap;
use std::sync::OnceLock;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};

use super::e2e_harness::runtime;
use super::lakekeeper::{
    self, WAREHOUSE_AUTHZ, WarehouseProfile, http_client, keycloak_client_credentials_token,
    keycloak_client_credentials_token_for, management_base, rest_namespace,
};
use super::opa_fixture::{
    OPA_ALLOWED, OPA_DENIED, OPA_DENIED_COLUMN, OPA_DENIED_MIXED, OPA_FILTERED, OPA_NAMESPACE,
    OPA_TABLES, seed_opa_tables,
};
use super::seed::{
    E2E_DIM_TABLE, E2E_FACT_TABLE, E2E_NAMESPACE, E2E_TABLE, SeedCatalogAuth,
    seed_events_table_with_auth, seed_star_schema_with_auth,
};

pub const AUTHZ_NAMESPACE: &str = "authz";
pub const TABLE_ALPHA: &str = "authz_alpha";
pub const TABLE_BETA: &str = "authz_beta";
pub const TABLE_MISSING: &str = "authz_missing";

/// The ids the permission-check test's `user_mapping` derives from its three Exasol users.
pub const MAPPED_ALLOWED: &str = "oidc~lk.allowed@lakehouse.test";
pub const MAPPED_DENIED: &str = "oidc~lk.denied@lakehouse.test";
pub const MAPPED_UNKNOWN: &str = "oidc~lk.unknown@lakehouse.test";

const ERROR_ID_PREFIX: &str = "Error ID: ";

/// The id every read check carries, so a denied and a missing table answer identically.
pub const CHECK_ID: &str = "read-data";

const RECREATE_HINT: &str = "Lakekeeper does not rebuild grants when its authz backend changes \
    after bootstrap; recreate the stack with `docker compose ... down -v`";

pub struct Principal {
    pub client_id: &'static str,
    pub client_secret: &'static str,
}

impl Principal {
    pub fn token(&self) -> String {
        keycloak_client_credentials_token_for(self.client_id, self.client_secret)
    }
}

pub const OPERATOR: Principal = Principal {
    client_id: lakekeeper::OAUTH_CLIENT_ID,
    client_secret: lakekeeper::OAUTH_CLIENT_SECRET,
};
pub const READER_A: Principal = Principal {
    client_id: "lakehouse-reader-a",
    client_secret: "lakehouse-reader-a-secret",
};
pub const READER_B: Principal = Principal {
    client_id: "lakehouse-reader-b",
    client_secret: "lakehouse-reader-b-secret",
};
pub const CHECKER: Principal = Principal {
    client_id: "lakehouse-checker",
    client_secret: "lakehouse-checker-secret",
};
/// The user whose grants the OPA policy checks.
pub const ANALYST: Principal = Principal {
    client_id: "lakehouse-opa-analyst",
    client_secret: "lakehouse-opa-analyst-secret",
};
/// The bridge's own identity, which sends the batch checks.
pub const BRIDGE: Principal = Principal {
    client_id: "lakehouse-opa-bridge",
    client_secret: "lakehouse-opa-bridge-secret",
};
const PRINCIPALS: [&Principal; 6] = [&OPERATOR, &READER_A, &READER_B, &CHECKER, &ANALYST, &BRIDGE];

/// A status and a body; a body that is not JSON (a 422 is plain text) is a JSON string.
pub struct Exchange {
    pub status: u16,
    pub body: Value,
}

impl Exchange {
    pub fn to_value(&self) -> Value {
        json!({"status": self.status, "body": self.body})
    }

    pub fn allowed(&self, check_id: &str) -> bool {
        self.body["results"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|r| r["id"].as_str() == Some(check_id))
            .and_then(|r| r["allowed"].as_bool())
            .unwrap_or_else(|| {
                panic!(
                    "batch-check answer (status {}) has no result for check '{check_id}': {}",
                    self.status, self.body
                )
            })
    }

    pub fn error_type(&self) -> Option<&str> {
        self.body["error"]["type"].as_str()
    }
}

fn get(url: &str, token: &str) -> Exchange {
    exchange(
        http_client().get(url).bearer_auth(token),
        &format!("GET {url}"),
    )
}

fn post(url: &str, token: &str, body: &Value) -> Exchange {
    exchange(
        http_client().post(url).bearer_auth(token).json(body),
        &format!("POST {url}"),
    )
}

fn exchange(request: reqwest::blocking::RequestBuilder, label: &str) -> Exchange {
    let resp = request
        .send()
        .unwrap_or_else(|e| panic!("Lakekeeper {label} failed to send: {e}"));
    let status = resp.status().as_u16();
    let text = resp.text().unwrap_or_else(|e| {
        panic!("Lakekeeper {label} answered {status} with an unreadable body: {e}")
    });
    let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
    Exchange { status, body }
}

fn expect_status(exchange: &Exchange, what: &str, accepted: &[u16]) {
    if accepted.contains(&exchange.status) {
        return;
    }
    if exchange.status == 403 {
        panic!("{what} returned 403: {}; {RECREATE_HINT}", exchange.body);
    }
    panic!(
        "{what} returned {} (expected one of {accepted:?}): {}",
        exchange.status, exchange.body
    );
}

pub fn lakekeeper_server_info() -> Value {
    let url = format!("{}/info", management_base());
    let exchange = get(&url, &keycloak_client_credentials_token());
    expect_status(&exchange, "Lakekeeper GET /info", &[200]);
    exchange.body
}

pub fn jwt_claims(token: &str) -> Value {
    let payload = token
        .split('.')
        .nth(1)
        .unwrap_or_else(|| panic!("access token is not a three-part JWT"));
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .unwrap_or_else(|e| panic!("JWT payload is not base64url: {e}"));
    serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("JWT payload is not JSON: {e}"))
}

pub fn whoami_id(principal: &Principal) -> String {
    let url = format!("{}/whoami", management_base());
    let exchange = get(&url, &principal.token());
    expect_status(&exchange, "Lakekeeper GET /whoami", &[200]);
    exchange.body["id"]
        .as_str()
        .unwrap_or_else(|| panic!("Lakekeeper whoami answered no id: {}", exchange.body))
        .to_string()
}

/// A principal exists in Lakekeeper only after it registers itself.
fn register(principal: &Principal) {
    let url = format!("{}/user", management_base());
    let exchange = post(&url, &principal.token(), &json!({}));
    expect_status(
        &exchange,
        &format!("Lakekeeper register of '{}'", principal.client_id),
        &[201, 409],
    );
}

/// What an export asks to do: in the `authz` namespace, or in the warehouse.
#[derive(Clone, Copy)]
pub enum Write {
    Commit(&'static str),
    CreateTable,
    CreateNamespace,
    CreateNamespaceInWarehouse,
}

/// Where a grant sits. A name that no fixture provisions is a dotted name of a namespace, or of a
/// table with its namespace, that a test created.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scope<'a> {
    Server,
    Project,
    Warehouse,
    Namespace(&'a str),
    Table(&'a str),
}

#[derive(Clone, Copy)]
pub struct Grant<'a> {
    pub scope: Scope<'a>,
    pub relation: &'static str,
}

/// Every scope a fixture grant can reach a fixture table through, so reconciling them all
/// leaves no stale inherited grant behind.
const ALL_SCOPES: [Scope<'static>; 16] = [
    Scope::Server,
    Scope::Project,
    Scope::Warehouse,
    Scope::Namespace(AUTHZ_NAMESPACE),
    Scope::Namespace(E2E_NAMESPACE),
    Scope::Namespace(OPA_NAMESPACE),
    Scope::Table(TABLE_ALPHA),
    Scope::Table(TABLE_BETA),
    Scope::Table(E2E_TABLE),
    Scope::Table(E2E_FACT_TABLE),
    Scope::Table(E2E_DIM_TABLE),
    Scope::Table(OPA_ALLOWED),
    Scope::Table(OPA_DENIED),
    Scope::Table(OPA_DENIED_COLUMN),
    Scope::Table(OPA_DENIED_MIXED),
    Scope::Table(OPA_FILTERED),
];

pub struct AuthzFixture {
    pub warehouse_id: String,
    namespace_ids: BTreeMap<&'static str, String>,
    table_ids: BTreeMap<&'static str, String>,
    principal_ids: BTreeMap<&'static str, String>,
}

impl AuthzFixture {
    pub fn principal_id(&self, principal: &Principal) -> &str {
        &self.principal_ids[principal.client_id]
    }

    fn namespace_id(&self, namespace: &str) -> String {
        match self.namespace_ids.get(namespace) {
            Some(id) => id.clone(),
            None => namespace_uuid(&self.warehouse_id, namespace),
        }
    }

    pub fn table_id(&self, table: &str) -> String {
        if let Some(id) = self.table_ids.get(table) {
            return id.clone();
        }
        let (namespace, name) = table
            .rsplit_once('.')
            .unwrap_or_else(|| panic!("'{table}' is neither a fixture table nor a dotted name"));
        table_uuid(&self.warehouse_id, namespace, name)
    }

    fn placeholders(&self) -> Vec<(String, &str)> {
        let mut pairs = vec![("<warehouse-id>".to_string(), self.warehouse_id.as_str())];
        for (table, id) in &self.table_ids {
            pairs.push((format!("<table-id:{table}>"), id));
        }
        for (client_id, id) in &self.principal_ids {
            pairs.push((format!("<principal:{client_id}>"), id));
        }
        pairs
    }

    /// Turns a fixture document (`{case, caller, request, response}`) into its committed form:
    /// the live warehouse, table and principal ids and the `Error ID:` value become placeholders.
    pub fn normalize(&self, live: &Value) -> Value {
        let mut text = live.to_string();
        for (placeholder, id) in self.placeholders() {
            text = text.replace(id, &placeholder);
        }
        let mut document: Value =
            serde_json::from_str(&text).expect("a substituted JSON document stays valid JSON");
        let stack = document.pointer_mut("/response/body/error/stack");
        for line in stack.and_then(Value::as_array_mut).into_iter().flatten() {
            if line
                .as_str()
                .is_some_and(|l| l.starts_with(ERROR_ID_PREFIX))
            {
                *line = json!(format!("{ERROR_ID_PREFIX}<error-id>"));
            }
        }
        document
    }

    pub fn carries_secret_or_live_id(&self, text: &str) -> bool {
        let secrets = PRINCIPALS.iter().map(|p| p.client_secret);
        let live_ids = self.placeholders().into_iter().map(|(_, id)| id);
        secrets
            .chain(live_ids)
            .chain(["eyJ"])
            .any(|forbidden| text.contains(forbidden))
    }

    pub fn read_check(&self, principal: &Principal, table: &str) -> Value {
        self.read_check_for_user(CHECK_ID, self.principal_id(principal), table)
    }

    pub fn read_check_for_user(&self, check_id: &str, user_id: &str, table: &str) -> Value {
        self.read_check_at(check_id, user_id, AUTHZ_NAMESPACE, table)
    }

    pub fn read_check_at(
        &self,
        check_id: &str,
        user_id: &str,
        namespace: &str,
        table: &str,
    ) -> Value {
        json!({
            "id": check_id,
            "identity": {"user": user_id},
            "operation": {"table": {
                "warehouse-id": self.warehouse_id,
                "namespace": [namespace],
                "table": table,
                "action": {"action": "read_data"},
            }},
        })
    }

    /// The check an export sends for `principal`, whose id is the action's name with dashes.
    pub fn write_check(&self, principal: &Principal, write: Write) -> Value {
        let wh = &self.warehouse_id;
        let (action, operation) = match write {
            Write::Commit(table) => (
                "commit",
                json!({"table": {
                    "warehouse-id": wh,
                    "namespace": [AUTHZ_NAMESPACE],
                    "table": table,
                    "action": {"action": "commit"},
                }}),
            ),
            Write::CreateTable => (
                "create-table",
                json!({"namespace": {
                    "warehouse-id": wh,
                    "namespace": [AUTHZ_NAMESPACE],
                    "action": {"action": "create_table"},
                }}),
            ),
            Write::CreateNamespace => (
                "create-namespace",
                json!({"namespace": {
                    "warehouse-id": wh,
                    "namespace": [AUTHZ_NAMESPACE],
                    "action": {"action": "create_namespace"},
                }}),
            ),
            Write::CreateNamespaceInWarehouse => (
                "create-namespace",
                json!({"warehouse": {
                    "warehouse-id": wh,
                    "action": {"action": "create_namespace"},
                }}),
            ),
        };
        json!({
            "id": action,
            "identity": {"user": self.principal_id(principal)},
            "operation": operation,
        })
    }

    fn assignments_url(&self, scope: Scope) -> String {
        let base = management_base();
        let wh = &self.warehouse_id;
        match scope {
            Scope::Server => format!("{base}/permissions/server/assignments"),
            Scope::Project => format!("{base}/permissions/project/assignments"),
            Scope::Warehouse => format!("{base}/permissions/warehouse/{wh}/assignments"),
            Scope::Namespace(namespace) => format!(
                "{base}/permissions/namespace/{}/assignments",
                self.namespace_id(namespace)
            ),
            Scope::Table(table) => format!(
                "{base}/permissions/warehouse/{wh}/table/{}/assignments",
                self.table_id(table)
            ),
        }
    }

    fn relations_of(&self, token: &str, scope: Scope, user_id: &str) -> Vec<String> {
        let url = self.assignments_url(scope);
        let exchange = get(&url, token);
        expect_status(
            &exchange,
            &format!("Lakekeeper GET {url} for user '{user_id}'"),
            &[200],
        );
        exchange.body["assignments"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|a| a["user"].as_str() == Some(user_id))
            .filter_map(|a| a["type"].as_str().map(str::to_string))
            .collect()
    }

    fn update_assignments(&self, token: &str, scope: Scope, user_id: &str, diff: &AssignmentDiff) {
        if diff.writes.is_empty() && diff.deletes.is_empty() {
            return;
        }
        let assignment = |relation: &&str| json!({"type": relation, "user": user_id});
        let body = json!({
            "writes": diff.writes.iter().map(assignment).collect::<Vec<_>>(),
            "deletes": diff.deletes.iter().map(assignment).collect::<Vec<_>>(),
        });
        let url = self.assignments_url(scope);
        let exchange = post(&url, token, &body);
        expect_status(
            &exchange,
            &format!("Lakekeeper POST {url} for user '{user_id}'"),
            &[200, 204],
        );
    }

    /// Reads first and writes only the absent grant, so a repeated run changes nothing.
    pub fn ensure_grant(&self, user_id: &str, grant: Grant) {
        let token = keycloak_client_credentials_token();
        let held = self.relations_of(&token, grant.scope, user_id);
        if !held.iter().any(|r| r == grant.relation) {
            let diff = AssignmentDiff {
                writes: vec![grant.relation],
                deletes: vec![],
            };
            self.update_assignments(&token, grant.scope, user_id, &diff);
        }
    }

    /// Takes `grant` from `user_id`, which must hold it.
    pub fn revoke(&self, user_id: &str, grant: Grant) {
        let diff = AssignmentDiff {
            writes: vec![],
            deletes: vec![grant.relation],
        };
        let token = keycloak_client_credentials_token();
        self.update_assignments(&token, grant.scope, user_id, &diff);
    }

    /// Replaces the principal's grants with exactly `grants`; a no-op when it already holds them.
    pub fn set_assignments(&self, principal: &Principal, grants: &[Grant]) {
        self.set_user_assignments(self.principal_id(principal), grants);
    }

    /// [`Self::set_assignments`] for a Lakekeeper id that need never have logged in. A grant on a
    /// scope that a test created stays until the test revokes it.
    pub fn set_user_assignments(&self, user_id: &str, grants: &[Grant]) {
        let token = keycloak_client_credentials_token();
        let created = grants.iter().map(|grant| grant.scope);
        for scope in ALL_SCOPES
            .into_iter()
            .chain(created.filter(|scope| !ALL_SCOPES.contains(scope)))
        {
            let wanted: Vec<&str> = grants
                .iter()
                .filter(|g| g.scope == scope)
                .map(|g| g.relation)
                .collect();
            let held = self.relations_of(&token, scope, user_id);
            let deletes: Vec<&str> = held
                .iter()
                .map(String::as_str)
                .filter(|r| !wanted.contains(r))
                .collect();
            let writes: Vec<&str> = wanted
                .iter()
                .copied()
                .filter(|r| !held.iter().any(|h| h == r))
                .collect();
            self.update_assignments(&token, scope, user_id, &AssignmentDiff { writes, deletes });
        }
    }
}

impl AuthzFixture {
    /// Gives `role_id` a grant at its scope, so a user reaches the table only through the role.
    pub fn ensure_role_grant(&self, role_id: &str, grant: Grant) {
        let token = keycloak_client_credentials_token();
        let url = self.assignments_url(grant.scope);
        let held = get(&url, &token);
        expect_status(&held, &format!("Lakekeeper GET {url}"), &[200]);
        let already = held.body["assignments"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|a| {
                a["role"].as_str() == Some(role_id) && a["type"].as_str() == Some(grant.relation)
            });
        if !already {
            let body = json!({"writes": [{"type": grant.relation, "role": role_id}]});
            let wrote = post(&url, &token, &body);
            expect_status(&wrote, &format!("Lakekeeper POST {url}"), &[200, 204]);
        }
    }
}

/// The id of the role named `name`, created on first use.
pub fn ensure_role(name: &str) -> String {
    let token = keycloak_client_credentials_token();
    let url = format!("{}/role", management_base());
    let created = post(&url, &token, &json!({"name": name}));
    expect_status(&created, "Lakekeeper create role", &[200, 201, 409]);
    let listed = get(&format!("{url}?name={name}"), &token);
    expect_status(&listed, "Lakekeeper list roles", &[200]);
    listed.body["roles"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|role| role["name"].as_str() == Some(name))
        .and_then(|role| role["id"].as_str())
        .unwrap_or_else(|| panic!("Lakekeeper lists no role named '{name}'"))
        .to_string()
}

/// Makes `user_id` an assignee of `role_id`; a no-op when it already is.
pub fn ensure_role_member(role_id: &str, user_id: &str) {
    let token = keycloak_client_credentials_token();
    let url = format!(
        "{}/permissions/role/{role_id}/assignments",
        management_base()
    );
    let held = get(&url, &token);
    expect_status(&held, &format!("Lakekeeper GET {url}"), &[200]);
    let already = held.body["assignments"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|a| a["user"].as_str() == Some(user_id) && a["type"].as_str() == Some("assignee"));
    if !already {
        let body = json!({"writes": [{"type": "assignee", "user": user_id}]});
        let wrote = post(&url, &token, &body);
        expect_status(&wrote, &format!("Lakekeeper POST {url}"), &[200, 204]);
    }
}

struct AssignmentDiff<'a> {
    writes: Vec<&'a str>,
    deletes: Vec<&'a str>,
}

fn catalog_url(warehouse_id: &str) -> String {
    format!("{}/v1/{warehouse_id}", lakekeeper::catalog_uri_host())
}

pub fn warehouse_id_by_name(name: &str) -> String {
    let url = format!("{}/warehouse", management_base());
    let exchange = get(&url, &keycloak_client_credentials_token());
    expect_status(&exchange, "Lakekeeper GET /warehouse", &[200]);
    exchange.body["warehouses"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|w| w["name"].as_str() == Some(name))
        .and_then(|w| w["id"].as_str())
        .unwrap_or_else(|| panic!("Lakekeeper lists no warehouse named '{name}'"))
        .to_string()
}

fn ensure_authz_namespace(warehouse_id: &str) -> String {
    let create = post(
        &format!("{}/namespaces", catalog_url(warehouse_id)),
        &keycloak_client_credentials_token(),
        &json!({"namespace": [AUTHZ_NAMESPACE]}),
    );
    expect_status(&create, "Lakekeeper create namespace", &[200, 409]);
    namespace_uuid(warehouse_id, AUTHZ_NAMESPACE)
}

fn namespace_uuid(warehouse_id: &str, namespace: &str) -> String {
    let url = format!(
        "{}/namespaces/{}",
        catalog_url(warehouse_id),
        rest_namespace(namespace)
    );
    let fetched = get(&url, &keycloak_client_credentials_token());
    expect_status(
        &fetched,
        &format!("Lakekeeper GET namespace '{namespace}'"),
        &[200],
    );
    fetched.body["properties"]["namespace_id"]
        .as_str()
        .unwrap_or_else(|| panic!("Lakekeeper namespace '{namespace}' answered no namespace_id"))
        .to_string()
}

/// Metadata-only: no data file is written, since only the table id matters to a check.
fn ensure_table(warehouse_id: &str, table: &str) -> String {
    let token = keycloak_client_credentials_token();
    let create = post(
        &format!(
            "{}/namespaces/{AUTHZ_NAMESPACE}/tables",
            catalog_url(warehouse_id)
        ),
        &token,
        &json!({
            "name": table,
            "schema": {
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}],
            },
        }),
    );
    expect_status(
        &create,
        &format!("Lakekeeper create table '{table}'"),
        &[200, 409],
    );
    table_uuid(warehouse_id, AUTHZ_NAMESPACE, table)
}

fn table_uuid(warehouse_id: &str, namespace: &str, table: &str) -> String {
    let url = format!(
        "{}/namespaces/{}/tables/{table}",
        catalog_url(warehouse_id),
        rest_namespace(namespace)
    );
    let fetched = get(&url, &keycloak_client_credentials_token());
    expect_status(
        &fetched,
        &format!("Lakekeeper GET table '{namespace}.{table}'"),
        &[200],
    );
    fetched.body["metadata"]["table-uuid"]
        .as_str()
        .unwrap_or_else(|| panic!("Lakekeeper table '{namespace}.{table}' answered no table-uuid"))
        .to_string()
}

/// The permission-check tests and the OPA tests scan these tables, so unlike the
/// fixture tables they hold data. Seeding is idempotent, so the tables and their ids survive
/// across runs.
fn ensure_seeded_data_tables(warehouse_id: &str) -> Vec<(&'static str, String)> {
    let auth = SeedCatalogAuth {
        token: Some(keycloak_client_credentials_token()),
        ..Default::default()
    };
    let host = lakekeeper::catalog_uri_host();
    runtime()
        .block_on(async {
            seed_events_table_with_auth(&host, WAREHOUSE_AUTHZ, auth.clone()).await?;
            seed_star_schema_with_auth(&host, WAREHOUSE_AUTHZ, auth.clone()).await?;
            seed_opa_tables(&host, auth).await
        })
        .unwrap_or_else(|e| panic!("seed the Lakekeeper warehouse '{WAREHOUSE_AUTHZ}': {e:#}"));
    let e2e = [E2E_TABLE, E2E_FACT_TABLE, E2E_DIM_TABLE].map(|t| (E2E_NAMESPACE, t));
    let opa = OPA_TABLES.map(|t| (OPA_NAMESPACE, t));
    e2e.into_iter()
        .chain(opa)
        .map(|(namespace, table)| (table, table_uuid(warehouse_id, namespace, table)))
        .collect()
}

/// Not cached: every call re-reconciles the grants. Prefer `ensure_authz_fixture`.
pub fn provision_authz_fixture() -> AuthzFixture {
    lakekeeper::lakekeeper_create_warehouse(&WarehouseProfile::authz());
    let warehouse_id = warehouse_id_by_name(WAREHOUSE_AUTHZ);

    let mut principal_ids = BTreeMap::new();
    for principal in PRINCIPALS {
        register(principal);
        principal_ids.insert(principal.client_id, whoami_id(principal));
    }

    let authz_namespace_id = ensure_authz_namespace(&warehouse_id);
    let mut table_ids: BTreeMap<&'static str, String> = [TABLE_ALPHA, TABLE_BETA]
        .into_iter()
        .map(|table| (table, ensure_table(&warehouse_id, table)))
        .collect();
    table_ids.extend(ensure_seeded_data_tables(&warehouse_id));
    let namespace_ids = BTreeMap::from([
        (AUTHZ_NAMESPACE, authz_namespace_id),
        (E2E_NAMESPACE, namespace_uuid(&warehouse_id, E2E_NAMESPACE)),
        (OPA_NAMESPACE, namespace_uuid(&warehouse_id, OPA_NAMESPACE)),
    ]);

    let fixture = AuthzFixture {
        warehouse_id,
        namespace_ids,
        table_ids,
        principal_ids,
    };
    let select = |table| Grant {
        scope: Scope::Table(table),
        relation: "select",
    };
    fixture.set_assignments(&READER_A, &[select(TABLE_ALPHA)]);
    // The OPA tests' CONNECTION logs in as this reader, which manages no grant.
    let reads_opa = Grant {
        scope: Scope::Namespace(OPA_NAMESPACE),
        relation: "select",
    };
    fixture.set_assignments(&READER_B, &[select(TABLE_BETA), reads_opa]);
    fixture.set_user_assignments(MAPPED_ALLOWED, &[select(E2E_TABLE)]);
    fixture.set_user_assignments(MAPPED_DENIED, &[select(TABLE_ALPHA)]);
    fixture.set_user_assignments(MAPPED_UNKNOWN, &[]);
    fixture.set_assignments(&ANALYST, &[select(OPA_ALLOWED), select(OPA_DENIED_COLUMN)]);
    // The bridge resolves the warehouse id from `/catalog/v1/config`, which needs `describe`,
    // and checks the analyst's grants, which needs `can_read_assignments`.
    let on_warehouse = |relation| Grant {
        scope: Scope::Warehouse,
        relation,
    };
    fixture.set_assignments(
        &BRIDGE,
        &[on_warehouse("describe"), on_warehouse("manage_grants")],
    );
    fixture
}

/// Idempotent; leaves each reader with exactly one table select in the `authz` namespace.
pub fn ensure_authz_fixture() -> &'static AuthzFixture {
    static FIXTURE: OnceLock<AuthzFixture> = OnceLock::new();
    FIXTURE.get_or_init(provision_authz_fixture)
}

pub fn batch_check_request(checks: &[Value]) -> Value {
    json!({"checks": checks, "error-on-not-found": false})
}

pub fn post_batch_check(caller_token: &str, request: &Value) -> Exchange {
    let url = format!("{}/action/batch-check", management_base());
    post(&url, caller_token, request)
}

pub fn batch_check(caller_token: &str, checks: &[Value]) -> Exchange {
    post_batch_check(caller_token, &batch_check_request(checks))
}

#[cfg(test)]
#[path = "lakekeeper_authz_tests.rs"]
mod tests;
