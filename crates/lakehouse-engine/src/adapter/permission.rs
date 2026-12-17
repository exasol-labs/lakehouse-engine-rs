//! The opt-in permission check, against Lakekeeper (#415) or against a Trino deployment's OPA
//! policy (#750): its CONNECTION fields, the `user_mapping` template, and the gate that authorizes
//! a request's tables. No other module names the template engine.

use crate::adapter::catalog_kind::CatalogKind;
use crate::adapter::column_notes::TableNotes;
use crate::connection::{CHECK_FIELD, MAPPING_FIELD, OPA_URI_FIELD};
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{
    CatalogSession, ConnectionCreds, OpaReadCheck, OpaTable, TableIdentifier, TableReadDecision,
    check_opa_policy_uri, lakekeeper_batch_check, lakekeeper_management_url, opa_read_decisions,
};
use minijinja::{AutoEscape, Environment, UndefinedBehavior, context};

const LAKEKEEPER: &str = "LAKEKEEPER";
const OPA_TRINO: &str = "OPA_TRINO";
/// The largest planned template renders in 19 units, a 5,000-entry lookup table in 8.
const RENDER_FUEL: u64 = 100_000;

/// The permission fields of one CONNECTION payload, an empty one read as absent.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PolicyFields<'a> {
    pub(crate) permission_check: Option<&'a str>,
    pub(crate) user_mapping: Option<&'a str>,
    pub(crate) opa_policy_uri: Option<&'a str>,
    pub(crate) opa_trino_catalog: Option<&'a str>,
}

/// The parsed permission fields of one CONNECTION. `Off` reads neither the other fields nor the
/// current user, so a CONNECTION without `permission_check` changes no request.
#[derive(Debug)]
pub(crate) enum PermissionSettings {
    Off,
    Enabled {
        mapping: Box<UserMapping>,
        policy: PolicySource,
    },
}

/// Who decides whether the mapped user may read a table.
#[derive(Debug, Clone)]
pub(crate) enum PolicySource {
    Lakekeeper,
    Opa {
        policy_uri: String,
        /// Absent means the CONNECTION's `warehouse`.
        trino_catalog: Option<String>,
    },
}

impl PolicySource {
    fn mode(&self) -> &'static str {
        match self {
            Self::Lakekeeper => LAKEKEEPER,
            Self::Opa { .. } => OPA_TRINO,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Lakekeeper => "Lakekeeper",
            Self::Opa { .. } => "OPA",
        }
    }

    /// What `user_mapping` maps the Exasol user to.
    fn identity(&self) -> &'static str {
        match self {
            Self::Lakekeeper => "Lakekeeper principal",
            Self::Opa { .. } => "Trino user",
        }
    }
}

impl PermissionSettings {
    /// Compiles `user_mapping` without rendering it, so createVirtualSchema, refresh, and
    /// setProperties reject a template syntax error without knowing any user.
    pub(crate) fn parse(fields: PolicyFields<'_>) -> Result<Self, UdfError> {
        let Some(value) = fields.permission_check else {
            return Ok(Self::Off);
        };
        let policy = if value.eq_ignore_ascii_case(LAKEKEEPER) {
            PolicySource::Lakekeeper
        } else if value.eq_ignore_ascii_case(OPA_TRINO) {
            let policy_uri = fields.opa_policy_uri.ok_or_else(|| {
                UdfError::User(format!(
                    "{CHECK_FIELD} = '{OPA_TRINO}' requires '{OPA_URI_FIELD}', the address of \
                     the OPA decision that the Trino deployment uses"
                ))
            })?;
            check_opa_policy_uri(policy_uri)?;
            PolicySource::Opa {
                policy_uri: policy_uri.to_string(),
                trino_catalog: fields.opa_trino_catalog.map(str::to_string),
            }
        } else {
            return Err(UdfError::User(format!(
                "unrecognized '{CHECK_FIELD}' value '{value}'; set it to '{LAKEKEEPER}' or \
                 '{OPA_TRINO}', or leave it absent to turn the permission check off"
            )));
        };
        let template = fields.user_mapping.ok_or_else(|| {
            UdfError::User(format!(
                "{CHECK_FIELD} = '{}' requires a '{MAPPING_FIELD}' template that maps the \
                 querying Exasol user to a {}",
                policy.mode(),
                policy.identity()
            ))
        })?;
        Ok(Self::Enabled {
            mapping: Box::new(UserMapping::compile(template)?),
            policy,
        })
    }

    /// Runs before any catalog request, so a CONNECTION the check cannot work with costs none.
    /// Each mode names the kinds it supports, so a new kind is refused without an edit here.
    pub(crate) fn require_connection(
        &self,
        kind: CatalogKind,
        catalog_uri: &str,
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let Self::Enabled { policy, .. } = self else {
            return Ok(());
        };
        let (supported, kinds) = match policy {
            PolicySource::Lakekeeper => (
                matches!(kind, CatalogKind::IcebergRest | CatalogKind::Lakekeeper),
                "the Iceberg REST or the LAKEKEEPER catalog kind",
            ),
            PolicySource::Opa { .. } => (
                kind == CatalogKind::IcebergRest,
                "the Iceberg REST catalog kind",
            ),
        };
        if !supported {
            return Err(UdfError::User(format!(
                "{CHECK_FIELD} = '{}' requires {kinds}",
                policy.mode()
            )));
        }
        match policy {
            PolicySource::Lakekeeper => lakekeeper_management_url(catalog_uri).map(drop),
            PolicySource::Opa { .. } if creds.has_catalog_auth() => Ok(()),
            PolicySource::Opa { .. } => Err(UdfError::User(format!(
                "{CHECK_FIELD} = '{OPA_TRINO}' requires a 'token', or a 'client_id' and \
                 'client_secret' pair, because OPA is asked with the catalog's bearer token"
            ))),
        }
    }

    /// Builds a pushdown request's check from the current user, which is read only while the
    /// check is on. A refused user fails the request, so a gated request never runs unchecked.
    pub(crate) fn check_for(
        &self,
        current_user: impl FnOnce() -> Option<String>,
    ) -> Result<PermissionCheck, UdfError> {
        let Self::Enabled { mapping, policy } = self else {
            return Ok(PermissionCheck::Off);
        };
        let user = current_user()
            .filter(|user| !user.is_empty())
            .ok_or_else(|| no_current_user(policy))?;
        let principal = mapping
            .principal_for(&user)
            .map_err(|reason| unmappable(policy, &user, &reason))?;
        Ok(PermissionCheck::Enforced(PermissionGate {
            user,
            principal,
            policy: policy.clone(),
        }))
    }
}

/// What one request enforces. Only a pushdown under the check is `Enforced`: createVirtualSchema,
/// refresh, and setProperties list as the CONNECTION's identity and check nothing.
pub(crate) enum PermissionCheck {
    Off,
    Enforced(PermissionGate),
}

/// The user name is a template value, never compiled; strict undefined, no loader, and fuel stop
/// injection. Principal uniqueness and ownership are unchecked: the template is the CONNECTION's.
#[derive(Debug)]
pub(crate) struct UserMapping {
    environment: Environment<'static>,
}

impl UserMapping {
    fn compile(source: &str) -> Result<Self, UdfError> {
        let mut environment = Environment::new();
        environment.set_undefined_behavior(UndefinedBehavior::Strict);
        environment.set_auto_escape_callback(|_| AutoEscape::None);
        environment.set_fuel(Some(RENDER_FUEL));
        environment.set_trim_blocks(true);
        environment.set_lstrip_blocks(true);
        environment
            .add_template_owned(MAPPING_FIELD, source.to_string())
            .map_err(|error| {
                UdfError::User(format!(
                    "the '{MAPPING_FIELD}' template does not compile: {}",
                    describe(&error)
                ))
            })?;
        Ok(Self { environment })
    }

    /// The id that the template renders for `user`, or why it renders none.
    pub(crate) fn principal_for(&self, user: &str) -> Result<String, String> {
        let rendered = self
            .environment
            .get_template(MAPPING_FIELD)
            .and_then(|template| template.render(context! { user }))
            .map_err(|error| format!("the template fails to render: {}", describe(&error)))?;
        let principal = rendered.trim();
        if principal.is_empty() {
            return Err("the template renders an empty principal".to_string());
        }
        if principal
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(format!(
                "the template renders the principal {principal:?}, which holds a whitespace or \
                 control character"
            ));
        }
        Ok(principal.to_string())
    }
}

fn no_current_user(policy: &PolicySource) -> UdfError {
    UdfError::User(format!(
        "the {} permission check refuses the query: the request names no current Exasol user, so \
         '{MAPPING_FIELD}' cannot map it to a {}",
        policy.name(),
        policy.identity()
    ))
}

fn unmappable(policy: &PolicySource, user: &str, reason: &str) -> UdfError {
    UdfError::User(format!(
        "the {} permission check refuses the query of Exasol user '{user}': '{MAPPING_FIELD}' \
         cannot map it to a {}, because {reason}",
        policy.name(),
        policy.identity()
    ))
}

fn describe(error: &minijinja::Error) -> String {
    let mut text = error.kind().to_string();
    if let Some(detail) = error.detail() {
        text = format!("{text}: {detail}");
    }
    if let Some(line) = error.line() {
        text = format!("{text} (line {line})");
    }
    text
}

/// Every column, a refused one included, by its source name: lower-casing the upper-cased name
/// Exasol holds does not always give it back.
fn source_columns(notes: &TableNotes<'_>) -> Result<Vec<String>, UdfError> {
    let declared = notes.declared_schema()?;
    let readable = declared.logical_schema.into_iter().map(|field| field.name);
    let refused = declared.refused_columns.into_iter();
    Ok(readable.chain(refused.map(|c| c.column_name)).collect())
}

/// One request's Exasol user, the id that `user_mapping` maps it to, and who decides for it.
pub(crate) struct PermissionGate {
    user: String,
    principal: String,
    policy: PolicySource,
}

impl PermissionGate {
    /// `tables` pairs each identifier with its column notes, which only OPA is asked about.
    pub(crate) async fn authorize(
        &self,
        session: &CatalogSession,
        tables: &[(TableIdentifier, TableNotes<'_>)],
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let names: Vec<&str> = tables
            .iter()
            .map(|(table, _)| table.name.as_str())
            .collect();
        let principal = &self.principal;
        match &self.policy {
            PolicySource::Lakekeeper => {
                let identifiers: Vec<_> = tables.iter().map(|(table, _)| table).collect();
                let decisions =
                    lakekeeper_batch_check(session, principal, &identifiers, creds).await?;
                self.verdict(
                    &names,
                    &decisions,
                    &format!(
                        "Lakekeeper denies read_data on each, or the table does not exist. Only a \
                         Lakekeeper grant that names the principal '{principal}' lets this user \
                         read a table"
                    ),
                )
            }
            PolicySource::Opa {
                policy_uri,
                trino_catalog,
            } => {
                let trino_catalog = trino_catalog.as_deref().unwrap_or(&creds.warehouse);
                let check = OpaReadCheck {
                    policy_uri,
                    trino_catalog,
                    trino_user: principal,
                };
                let opa_tables = tables
                    .iter()
                    .map(|(table, notes)| {
                        Ok(OpaTable {
                            table: &table.name,
                            columns: source_columns(notes)?,
                        })
                    })
                    .collect::<Result<Vec<_>, UdfError>>()?;
                let decisions = opa_read_decisions(session, &check, &opa_tables, creds).await?;
                let denied = if decisions.catalog_allowed {
                    "SelectFromColumns on each"
                } else {
                    "AccessCatalog, and with it every table,"
                };
                self.verdict(
                    &names,
                    &decisions.tables,
                    &format!(
                        "The policy at {OPA_URI_FIELD} '{policy_uri}' denies {denied} in the \
                         Trino catalog '{trino_catalog}'. One denied column denies the whole \
                         table, even when the query does not read that column"
                    ),
                )
            }
        }
    }

    /// A table without an allowing decision counts as denied, so an answer that covers fewer
    /// tables than the request reads never admits it.
    fn verdict(
        &self,
        tables: &[&str],
        decisions: &[TableReadDecision],
        explanation: &str,
    ) -> Result<(), UdfError> {
        let mut denied: Vec<&str> = Vec::new();
        for table in tables {
            let allowed = decisions
                .iter()
                .any(|decision| decision.table == *table && decision.allowed);
            if !allowed && !denied.contains(table) {
                denied.push(table);
            }
        }
        if denied.is_empty() {
            return Ok(());
        }
        Err(UdfError::User(format!(
            "the {} permission check refuses the query: Exasol user '{}', mapped by \
             '{MAPPING_FIELD}' to the {} '{}', may not read {}. {explanation}",
            self.policy.name(),
            self.user,
            self.policy.identity(),
            self.principal,
            denied.join(", ")
        )))
    }
}

#[cfg(test)]
#[path = "permission_tests.rs"]
mod tests;
