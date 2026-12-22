//! The permission policy of a CONNECTION payload, for the virtual schema adapter and the export
//! alike: its fields, the catalog each policy needs, and the `user_mapping` template. It decides
//! no table. No other module names the template engine.

use crate::connection::{
    CHECK_FIELD, MAPPING_FIELD, OPA_CATALOG_FIELD, OPA_ROW_FILTERS_FIELD, OPA_URI_FIELD,
};
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{ConnectionCreds, check_opa_uri, lakekeeper_management_url};
use minijinja::{AutoEscape, Environment, UndefinedBehavior, context};

pub(crate) const LAKEKEEPER: &str = "LAKEKEEPER";
pub(crate) const OPA_TRINO: &str = "OPA_TRINO";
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
    pub(crate) fn mode(&self) -> &'static str {
        match self {
            Self::Lakekeeper => LAKEKEEPER,
            Self::Opa { .. } => OPA_TRINO,
        }
    }

    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Lakekeeper => "Lakekeeper",
            Self::Opa { .. } => "OPA",
        }
    }

    /// What `user_mapping` maps the Exasol user to.
    pub(crate) fn identity(&self) -> &'static str {
        match self {
            Self::Lakekeeper => "Lakekeeper principal",
            Self::Opa { .. } => "Trino user",
        }
    }
}

/// The Exasol user of one statement, the id that `user_mapping` maps it to, and who decides for it.
#[derive(Clone)]
pub(crate) struct MappedUser {
    pub(crate) user: String,
    pub(crate) principal: String,
    pub(crate) policy: PolicySource,
}

impl PermissionSettings {
    /// The policy of CONNECTION `name`'s password, refused before any request when a field is
    /// invalid. Its error names the CONNECTION.
    pub(crate) fn read(name: &str, json: &serde_json::Value) -> Result<Self, UdfError> {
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

    /// Refuses a catalog address or credentials that the policy cannot be asked with.
    pub(crate) fn require_catalog(
        &self,
        catalog_uri: &str,
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let Self::Enabled { policy, .. } = self else {
            return Ok(());
        };
        match policy {
            PolicySource::Lakekeeper => lakekeeper_management_url(catalog_uri).map(drop),
            PolicySource::Opa { .. } if creds.has_catalog_auth() => Ok(()),
            PolicySource::Opa { .. } => Err(UdfError::User(format!(
                "{CHECK_FIELD} = '{OPA_TRINO}' requires a 'token', or a 'client_id' and \
                 'client_secret' pair, because OPA is asked with the catalog's bearer token"
            ))),
        }
    }

    /// The statement's user under the policy, or `None` while the check is off, which reads no
    /// user. A user the template cannot map is refused; `operation` names what the error refuses.
    pub(crate) fn mapped_user(
        &self,
        operation: &str,
        current_user: impl FnOnce() -> Option<String>,
    ) -> Result<Option<MappedUser>, UdfError> {
        let Self::Enabled { mapping, policy } = self else {
            return Ok(None);
        };
        let user = current_user()
            .filter(|user| !user.is_empty())
            .ok_or_else(|| no_current_user(policy, operation))?;
        let principal = mapping
            .principal_for(&user)
            .map_err(|reason| unmappable(policy, operation, &user, &reason))?;
        Ok(Some(MappedUser {
            user,
            principal,
            policy: policy.clone(),
        }))
    }
}

/// A permission policy field, empty read as absent. Another JSON type is refused, so a policy is
/// never dropped silently.
fn policy_field<'a>(
    name: &str,
    json: &'a serde_json::Value,
    field: &str,
) -> Result<Option<&'a str>, UdfError> {
    match json.get(field) {
        None => Ok(None),
        Some(serde_json::Value::String(value)) => {
            Ok(Some(value.as_str()).filter(|v| !v.is_empty()))
        }
        Some(_) => Err(UdfError::User(format!(
            "CONNECTION '{name}' field '{field}' must be a JSON string"
        ))),
    }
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
    fn principal_for(&self, user: &str) -> Result<String, String> {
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

fn no_current_user(policy: &PolicySource, operation: &str) -> UdfError {
    UdfError::User(format!(
        "the {} permission check refuses the {operation}: the request names no current Exasol \
         user, so '{MAPPING_FIELD}' cannot map it to a {}",
        policy.name(),
        policy.identity()
    ))
}

fn unmappable(policy: &PolicySource, operation: &str, user: &str, reason: &str) -> UdfError {
    UdfError::User(format!(
        "the {} permission check refuses the {operation} of Exasol user '{user}': \
         '{MAPPING_FIELD}' cannot map it to a {}, because {reason}",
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

#[cfg(test)]
#[path = "permission_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "permission_test_support_tests.rs"]
pub(crate) mod test_support;
