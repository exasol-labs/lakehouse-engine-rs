//! The opt-in permission check, against Lakekeeper (#415) or against a Trino deployment's OPA
//! policy (#750): its CONNECTION fields, the `user_mapping` template, and the gates that authorize
//! a request's tables and an export's writes. No other module names the template engine.

use crate::adapter::catalog_kind::CatalogKind;
use crate::adapter::virtual_table::VirtualTable;
use crate::connection::{
    CHECK_FIELD, MAPPING_FIELD, OPA_CATALOG_FIELD, OPA_ROW_FILTERS_FIELD, OPA_URI_FIELD,
    policy_field,
};
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{
    CatalogSession, CatalogWrite, ConnectionCreds, OpaReadCheck, OpaTable, TableReadDecision,
    check_opa_uri, lakekeeper_batch_check, lakekeeper_management_url, lakekeeper_write_check,
    opa_read_decisions, opa_row_filters, trino_name,
};
use minijinja::{AutoEscape, Environment, UndefinedBehavior, context};
use vs_expression::{Expr, parse_trino_row_filter};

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
    pub(crate) opa_row_filters_uri: Option<&'a str>,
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
        /// Absent means no table is filtered.
        row_filters_uri: Option<String>,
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
    /// The settings of the password `json` of CONNECTION `name`, read alike for the adapter and
    /// the export.
    pub(crate) fn of_connection(name: &str, json: &serde_json::Value) -> Result<Self, UdfError> {
        Self::parse(PolicyFields {
            permission_check: policy_field(name, json, CHECK_FIELD)?,
            user_mapping: policy_field(name, json, MAPPING_FIELD)?,
            opa_policy_uri: policy_field(name, json, OPA_URI_FIELD)?,
            opa_row_filters_uri: policy_field(name, json, OPA_ROW_FILTERS_FIELD)?,
            opa_trino_catalog: policy_field(name, json, OPA_CATALOG_FIELD)?,
        })
        .map_err(|error| UdfError::User(format!("CONNECTION '{name}': {error}")))
    }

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
            check_opa_uri(OPA_URI_FIELD, policy_uri)?;
            if let Some(row_filters_uri) = fields.opa_row_filters_uri {
                check_opa_uri(OPA_ROW_FILTERS_FIELD, row_filters_uri)?;
            }
            PolicySource::Opa {
                policy_uri: policy_uri.to_string(),
                row_filters_uri: fields.opa_row_filters_uri.map(str::to_string),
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
    /// The kind is compared, not matched, so a new kind is refused without an edit here.
    pub(crate) fn require_connection(
        &self,
        kind: CatalogKind,
        catalog_uri: &str,
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let Self::Enabled { policy, .. } = self else {
            return Ok(());
        };
        if !matches!(kind, CatalogKind::IcebergRest | CatalogKind::Lakekeeper) {
            return Err(UdfError::User(format!(
                "{CHECK_FIELD} = '{}' requires the Iceberg REST or the LAKEKEEPER catalog kind",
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

/// An export's Exasol user and the Lakekeeper principal whose grants decide what it may write.
#[derive(Debug, Clone)]
pub(crate) struct WriteGate {
    user: String,
    principal: String,
}

impl WriteGate {
    /// The gate of an export through the catalog at `catalog_uri`, or `None` while the check is
    /// off. Sends no request, so a refused CONNECTION or user costs none.
    pub(crate) fn of_export(
        settings: &PermissionSettings,
        catalog_uri: &str,
        creds: &ConnectionCreds,
        current_user: impl FnOnce() -> Option<String>,
    ) -> Result<Option<Self>, UdfError> {
        if let PermissionSettings::Enabled {
            policy: PolicySource::Opa { .. },
            ..
        } = settings
        {
            return Err(UdfError::User(format!(
                "{CHECK_FIELD} = '{OPA_TRINO}' decides reads only, so the export refuses the \
                 CONNECTION; an export applies only {CHECK_FIELD} = '{LAKEKEEPER}'"
            )));
        }
        settings.require_connection(CatalogKind::IcebergRest, catalog_uri, creds)?;
        match settings.check_for(current_user)? {
            PermissionCheck::Off => Ok(None),
            PermissionCheck::Enforced(PermissionGate {
                user, principal, ..
            }) => Ok(Some(Self { user, principal })),
        }
    }

    /// Refuses `write` unless Lakekeeper allows it to the principal.
    pub(crate) async fn authorize(
        &self,
        session: &CatalogSession,
        write: CatalogWrite<'_>,
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        if lakekeeper_write_check(session, &self.principal, write, creds).await? {
            return Ok(());
        }
        Err(self.denial(write))
    }

    fn denial(&self, write: CatalogWrite<'_>) -> UdfError {
        let (refused, scope, grant) = match write {
            CatalogWrite::Append(table) => (
                format!("append to table {table}"),
                format!("table {table}"),
                "modify",
            ),
            CatalogWrite::CreateTable(table) => (
                format!("create table {table}"),
                format!("namespace {}", table.namespace.as_ref().join(".")),
                "create",
            ),
            CatalogWrite::CreateNamespace(namespace) => (
                format!("create namespace {}", namespace.as_ref().join(".")),
                "the warehouse".to_string(),
                "create",
            ),
        };
        let (user, principal) = (&self.user, &self.principal);
        UdfError::User(format!(
            "the Lakekeeper permission check refuses the export: Exasol user '{user}', mapped by \
             '{MAPPING_FIELD}' to the Lakekeeper principal '{principal}', may not {refused}. \
             Lakekeeper denies {} on {scope}, which the grant '{grant}' to the principal allows",
            write.action()
        ))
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

/// What one check admitted of a table: Lakekeeper decides the whole table, OPA only the column
/// set it was asked about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Admission {
    WholeTable,
    Columns(Vec<String>),
}

/// A table and the source names of the columns a request reads from it.
pub(crate) struct TableRead<'a> {
    pub(crate) table: &'a VirtualTable,
    pub(crate) columns: Vec<&'a str>,
}

impl TableRead<'_> {
    fn columns(&self) -> Vec<String> {
        self.columns.iter().map(ToString::to_string).collect()
    }
}

/// One request's Exasol user, the id that `user_mapping` maps it to, and who decides for it.
pub(crate) struct PermissionGate {
    user: String,
    principal: String,
    policy: PolicySource,
}

impl PermissionGate {
    /// Admits every table of `tables`, keyed by its source name, or refuses them all. Only OPA is
    /// asked about the columns.
    pub(crate) async fn authorize(
        &self,
        session: &CatalogSession,
        tables: &[TableRead<'_>],
        creds: &ConnectionCreds,
    ) -> Result<Vec<(String, Admission)>, UdfError> {
        let principal = &self.principal;
        let (decisions, explanation) = match &self.policy {
            PolicySource::Lakekeeper => {
                let identifiers: Vec<_> = tables.iter().map(|read| &read.table.source).collect();
                let decisions =
                    lakekeeper_batch_check(session, principal, &identifiers, creds).await?;
                let explanation = format!(
                    "Lakekeeper denies read_data on each, or the table does not exist. Only a \
                     Lakekeeper grant that names the principal '{principal}' lets this user read \
                     a table"
                );
                (decisions, explanation)
            }
            PolicySource::Opa {
                policy_uri,
                trino_catalog,
                ..
            } => {
                let check = self.opa_check(trino_catalog, creds);
                let trino_catalog = check.trino_catalog;
                let opa_tables: Vec<_> = tables
                    .iter()
                    .map(|read| OpaTable {
                        table: &read.table.source.name,
                        columns: read.columns(),
                    })
                    .collect();
                let decisions =
                    opa_read_decisions(session, policy_uri, &check, &opa_tables, creds).await?;
                let denied = if decisions.catalog_allowed {
                    "SelectFromColumns on each"
                } else {
                    "AccessCatalog, and with it every table,"
                };
                let explanation = format!(
                    "The policy at {OPA_URI_FIELD} '{policy_uri}' denies {denied} in the Trino \
                     catalog '{trino_catalog}'"
                );
                (decisions.tables, explanation)
            }
        };
        self.admissions(tables, &decisions, &explanation)
    }

    /// Whether this check applies row filters: only OPA, and only with a row-filter address.
    pub(crate) fn filters_rows(&self) -> bool {
        matches!(
            self.policy,
            PolicySource::Opa {
                row_filters_uri: Some(_),
                ..
            }
        )
    }

    /// The `AND` of every row filter OPA keeps for `table` and the mapped user, over `table`'s
    /// declared columns, or `None` when no filter applies. Trino checks a filter's columns under
    /// its `identity`, so only the mapped user's own filters apply. A refusal names the construct
    /// at fault, never the filter, which is policy.
    pub(crate) async fn row_filter(
        &self,
        session: &CatalogSession,
        table: &VirtualTable,
        creds: &ConnectionCreds,
    ) -> Result<Option<Expr>, UdfError> {
        let PolicySource::Opa {
            row_filters_uri: Some(row_filters_uri),
            trino_catalog,
            ..
        } = &self.policy
        else {
            return Ok(None);
        };
        let check = self.opa_check(trino_catalog, creds);
        let name = &table.source.name;
        let filters = opa_row_filters(session, row_filters_uri, &check, name, creds)
            .await
            .map_err(|error| {
                UdfError::User(format!(
                    "the OPA row filters for table '{name}' and Exasol user '{}' cannot be read: \
                     {error}",
                    self.user
                ))
            })?;
        let columns = table.filter_columns();
        let parsed = filters
            .into_iter()
            .map(|filter| {
                if filter
                    .identity
                    .is_some_and(|identity| identity != self.principal)
                {
                    return Err(UdfError::User(format!(
                        "the OPA row filter at {OPA_ROW_FILTERS_FIELD} for table '{name}' names \
                         another identity, and the adapter applies a row filter only as the \
                         querying user"
                    )));
                }
                parse_trino_row_filter(&filter.expression, &columns, &self.principal).map_err(
                    |reason| {
                        UdfError::User(format!(
                            "the OPA row filter at {OPA_ROW_FILTERS_FIELD} for table '{name}' and \
                         Exasol user '{}' refuses the query: the filter {reason}",
                            self.user
                        ))
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Expr::conjoin(parsed))
    }

    /// Who asks OPA, under the names the policy knows.
    fn opa_check<'a>(
        &'a self,
        trino_catalog: &'a Option<String>,
        creds: &'a ConnectionCreds,
    ) -> OpaReadCheck<'a> {
        OpaReadCheck {
            trino_catalog: trino_catalog.as_deref().unwrap_or(&creds.warehouse),
            trino_user: &self.principal,
        }
    }

    /// What `decisions` admit of `tables`: Lakekeeper the whole table, OPA the columns it was
    /// asked about. A table without an allowing decision counts as denied, so an answer that
    /// covers fewer tables than the request reads never admits it.
    fn admissions(
        &self,
        tables: &[TableRead<'_>],
        decisions: &[TableReadDecision],
        explanation: &str,
    ) -> Result<Vec<(String, Admission)>, UdfError> {
        let mut denied: Vec<String> = Vec::new();
        for read in tables {
            let name = read.table.source.name.as_str();
            let allowed = decisions
                .iter()
                .any(|decision| decision.table == name && decision.allowed);
            let label = self.denial_label(name, &read.columns);
            if !allowed && !denied.contains(&label) {
                denied.push(label);
            }
        }
        if !denied.is_empty() {
            return Err(UdfError::User(format!(
                "the {} permission check refuses the query: Exasol user '{}', mapped by \
                 '{MAPPING_FIELD}' to the {} '{}', may not read {}. {explanation}",
                self.policy.name(),
                self.user,
                self.policy.identity(),
                self.principal,
                denied.join(", ")
            )));
        }
        Ok(tables
            .iter()
            .map(|read| {
                let admission = match self.policy {
                    PolicySource::Lakekeeper => Admission::WholeTable,
                    PolicySource::Opa { .. } => Admission::Columns(read.columns()),
                };
                (read.table.source.name.clone(), admission)
            })
            .collect())
    }

    /// How a denial names `table`. OPA's names the columns its request asked about, lower-cased
    /// as OPA received them, as Trino's denial names the requested columns.
    fn denial_label(&self, table: &str, columns: &[&str]) -> String {
        match self.policy {
            PolicySource::Lakekeeper => table.to_string(),
            PolicySource::Opa { .. } if columns.is_empty() => format!("{table} (no column)"),
            PolicySource::Opa { .. } => {
                let asked: Vec<String> = columns.iter().map(|c| trino_name(c)).collect();
                format!("{table} (columns {})", asked.join(", "))
            }
        }
    }
}

#[cfg(test)]
#[path = "permission_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "permission_test_support_tests.rs"]
pub(crate) mod test_support;
