//! The opt-in Lakekeeper permission check (#415): its CONNECTION fields, the `user_mapping` template,
//! and the gate that authorizes a request's tables. No other module names the template engine.

use crate::adapter::catalog_kind::CatalogKind;
use crate::connection::{CHECK_FIELD, MAPPING_FIELD};
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{
    CatalogSession, ConnectionCreds, TableIdentifier, TableReadDecision, lakekeeper_batch_check,
    lakekeeper_management_url,
};
use minijinja::{AutoEscape, Environment, UndefinedBehavior, context};

const LAKEKEEPER: &str = "LAKEKEEPER";
/// The largest planned template renders in 19 units, a 5,000-entry lookup table in 8.
const RENDER_FUEL: u64 = 100_000;

const REQUIRES_LAKEKEEPER_CAPABLE_KIND: &str =
    "permission_check = 'LAKEKEEPER' requires the Iceberg REST or the LAKEKEEPER catalog kind";

/// The parsed permission fields of one CONNECTION. `Off` reads neither `user_mapping` nor the
/// current user, so a CONNECTION without `permission_check` changes no request.
#[derive(Debug)]
pub(crate) enum PermissionSettings {
    Off,
    Lakekeeper(Box<UserMapping>),
}

impl PermissionSettings {
    /// Compiles `user_mapping` without rendering it, so createVirtualSchema, refresh, and
    /// setProperties reject a template syntax error without knowing any user.
    pub(crate) fn parse(
        permission_check: Option<&str>,
        user_mapping: Option<&str>,
    ) -> Result<Self, UdfError> {
        let Some(value) = permission_check else {
            return Ok(Self::Off);
        };
        if !value.eq_ignore_ascii_case(LAKEKEEPER) {
            return Err(UdfError::User(format!(
                "unrecognized '{CHECK_FIELD}' value '{value}'; set it to '{LAKEKEEPER}', \
                 or leave it absent to turn the permission check off"
            )));
        }
        let template = user_mapping.ok_or_else(|| {
            UdfError::User(format!(
                "{CHECK_FIELD} = '{LAKEKEEPER}' requires a '{MAPPING_FIELD}' template that \
                 maps the querying Exasol user to a Lakekeeper principal"
            ))
        })?;
        Ok(Self::Lakekeeper(Box::new(UserMapping::compile(template)?)))
    }

    /// Runs before any catalog request, so a wrong kind costs none. A comparison, not a
    /// match, so a new kind is refused without an edit here.
    pub(crate) fn require_supported_kind(&self, kind: CatalogKind) -> Result<(), UdfError> {
        match self {
            Self::Lakekeeper(_)
                if !matches!(kind, CatalogKind::IcebergRest | CatalogKind::Lakekeeper) =>
            {
                Err(UdfError::User(REQUIRES_LAKEKEEPER_CAPABLE_KIND.into()))
            }
            Self::Lakekeeper(_) | Self::Off => Ok(()),
        }
    }

    /// Runs before any catalog request, so a URI with no management URL is refused uncontacted.
    pub(crate) fn require_management_url(&self, catalog_uri: &str) -> Result<(), UdfError> {
        match self {
            Self::Lakekeeper(_) => lakekeeper_management_url(catalog_uri).map(drop),
            Self::Off => Ok(()),
        }
    }

    /// Builds a pushdown request's check from the current user, which is read only while the
    /// check is on. A refused user fails the request, so a gated request never runs unchecked.
    pub(crate) fn check_for(
        &self,
        current_user: impl FnOnce() -> Option<String>,
    ) -> Result<PermissionCheck, UdfError> {
        let Self::Lakekeeper(mapping) = self else {
            return Ok(PermissionCheck::Off);
        };
        let user = current_user()
            .filter(|user| !user.is_empty())
            .ok_or_else(no_current_user)?;
        let principal = mapping.principal_for(&user)?;
        Ok(PermissionCheck::Enforced(PermissionGate {
            user,
            principal,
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

    pub(crate) fn principal_for(&self, user: &str) -> Result<String, UdfError> {
        let rendered = self
            .environment
            .get_template(MAPPING_FIELD)
            .and_then(|template| template.render(context! { user }))
            .map_err(|error| {
                unmappable(
                    user,
                    &format!("the template fails to render: {}", describe(&error)),
                )
            })?;
        let principal = rendered.trim();
        if principal.is_empty() {
            return Err(unmappable(user, "the template renders an empty principal"));
        }
        if principal
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(unmappable(
                user,
                &format!(
                    "the template renders the principal {principal:?}, which holds a whitespace \
                     or control character"
                ),
            ));
        }
        Ok(principal.to_string())
    }
}

fn no_current_user() -> UdfError {
    UdfError::User(format!(
        "the Lakekeeper permission check refuses the query: the request names no \
         current Exasol user, so '{MAPPING_FIELD}' cannot map it to a Lakekeeper principal"
    ))
}

fn unmappable(user: &str, reason: &str) -> UdfError {
    UdfError::User(format!(
        "the Lakekeeper permission check refuses the query of Exasol user '{user}': \
         '{MAPPING_FIELD}' cannot map it to a Lakekeeper principal, because {reason}"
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

/// One request's Exasol user and the Lakekeeper principal that `user_mapping` maps it to.
pub(crate) struct PermissionGate {
    user: String,
    principal: String,
}

impl PermissionGate {
    pub(crate) async fn authorize(
        &self,
        session: &CatalogSession,
        tables: &[&TableIdentifier],
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let decisions = lakekeeper_batch_check(session, &self.principal, tables, creds).await?;
        let names: Vec<&str> = tables.iter().map(|table| table.name.as_str()).collect();
        self.verdict(&names, &decisions)
    }

    /// A table without an allowing decision counts as denied, so an answer that covers fewer
    /// tables than the request reads never admits it.
    fn verdict(&self, tables: &[&str], decisions: &[TableReadDecision]) -> Result<(), UdfError> {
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
        let (user, principal) = (&self.user, &self.principal);
        Err(UdfError::User(format!(
            "the Lakekeeper permission check refuses the query: Exasol user '{user}', mapped by \
             '{MAPPING_FIELD}' to the Lakekeeper principal '{principal}', may not read {}. \
             Lakekeeper denies read_data on each, or the table does not exist. Only a Lakekeeper \
             grant that names the principal '{principal}' lets this user read a table",
            denied.join(", ")
        )))
    }
}

#[cfg(test)]
#[path = "permission_tests.rs"]
mod tests;
