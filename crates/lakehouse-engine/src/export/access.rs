//! The `LAKEKEEPER` permission check of an export: which policies the export applies, the
//! Lakekeeper action that each step needs, and the refusal of a user who lacks it.

use super::refusal;
use super::signature::SpecSigner;
use crate::connection::{CHECK_FIELD, MAPPING_FIELD};
use crate::permission::{LAKEKEEPER, MappedUser, OPA_TRINO, PermissionSettings, PolicySource};
use exasol_udf_sdk::error::UdfError;
use iceberg::NamespaceIdent;
use lakehouse_catalog::{
    CatalogSession, ConnectionCreds, LakekeeperCheck, lakekeeper_batch_check,
    lakekeeper_management_url,
};

/// What the export enforces while the permission check is on: the exporting user's grants, and
/// that the export signed the writer specs the user runs.
#[derive(Clone)]
pub(super) struct ExportAccess {
    exporter: MappedUser,
    signer: SpecSigner,
}

/// Refuses CONNECTION `name` when the export cannot apply its policy: `OPA_TRINO`, or
/// `LAKEKEEPER` at a catalog `address` that names no management API.
pub(super) fn refuse_unenforceable(
    name: &str,
    settings: &PermissionSettings,
    address: &str,
) -> Result<(), UdfError> {
    let PermissionSettings::Enabled { policy, .. } = settings else {
        return Ok(());
    };
    match policy {
        PolicySource::Lakekeeper => lakekeeper_management_url(address)
            .map(drop)
            .map_err(|error| refusal(format_args!("CONNECTION '{name}': {error}"))),
        PolicySource::Opa { .. } => Err(refusal(format_args!(
            "CONNECTION '{name}' sets {CHECK_FIELD} = '{OPA_TRINO}', but the export applies only \
             the {LAKEKEEPER} permission check"
        ))),
    }
}

impl ExportAccess {
    /// Maps the exporting user while the check is on, `None` while it is off. `password` is the
    /// CONNECTION's.
    pub(super) fn of(
        settings: &PermissionSettings,
        password: &str,
        current_user: impl FnOnce() -> Option<String>,
    ) -> Result<Option<Self>, UdfError> {
        let PermissionSettings::Enabled { mapping, policy } = settings else {
            return Ok(None);
        };
        let exporter = mapping
            .map_current_user(policy, "export", current_user())
            .map_err(refusal)?;
        let signer = SpecSigner::new(password, &exporter.user);
        Ok(Some(Self { exporter, signer }))
    }

    /// The signature of `spec`, a writer spec without its signature.
    pub(super) fn sign(&self, spec: &str) -> String {
        self.signer.sign(spec)
    }

    /// Refuses a writer spec through CONNECTION `name` that the export did not sign for this user.
    pub(super) fn require_signed(
        &self,
        name: &str,
        spec: &str,
        signature: Option<&str>,
    ) -> Result<(), UdfError> {
        if signature.is_some_and(|signature| self.signer.verifies(spec, signature)) {
            return Ok(());
        }
        Err(refusal(format_args!(
            "the export did not generate this writer spec for Exasol user '{}' and CONNECTION \
             '{name}' as it is now; run EXPORT ... INTO SCRIPT instead of calling the script",
            self.exporter.user
        )))
    }

    /// Asks Lakekeeper for `check` and refuses the export unless the user's principal may do it.
    pub(super) async fn require(
        &self,
        session: &CatalogSession,
        creds: &ConnectionCreds,
        check: LakekeeperCheck,
    ) -> Result<(), UdfError> {
        let checks = [check];
        let decisions =
            lakekeeper_batch_check(session, &self.exporter.principal, &checks, creds).await?;
        if decisions == [true] {
            return Ok(());
        }
        let [check] = &checks;
        Err(self.denial(check, &creds.warehouse))
    }

    fn denial(&self, check: &LakekeeperCheck, warehouse: &str) -> UdfError {
        let (target, grant) = match check {
            LakekeeperCheck::ReadTable(table) => (format!("table {}", table.name), "select"),
            LakekeeperCheck::CommitToTable(table) => (format!("table {table}"), "modify"),
            LakekeeperCheck::CreateTableIn(namespace)
            | LakekeeperCheck::CreateNamespaceIn(namespace) => {
                (format!("namespace {}", namespace.join(".")), "create")
            }
            LakekeeperCheck::CreateNamespaceInWarehouse => {
                (format!("warehouse {warehouse}"), "create")
            }
        };
        refusal(format_args!(
            "the Lakekeeper permission check refuses the export: Exasol user '{}', mapped by \
             '{MAPPING_FIELD}' to the Lakekeeper principal '{}', lacks the action {} on {target}, \
             which a Lakekeeper grant such as {grant} includes",
            self.exporter.user,
            self.exporter.principal,
            check.action(),
        ))
    }
}

/// What an export that creates a table in `namespace` needs, where `missing` are the levels of
/// `namespace` that do not exist, top-down: a missing level is created in its nearest existing
/// parent.
pub(super) fn creation_check(
    namespace: &NamespaceIdent,
    missing: &[NamespaceIdent],
) -> LakekeeperCheck {
    match missing.first().map(NamespaceIdent::parent) {
        None => LakekeeperCheck::CreateTableIn(namespace.clone()),
        Some(Some(parent)) => LakekeeperCheck::CreateNamespaceIn(parent),
        Some(None) => LakekeeperCheck::CreateNamespaceInWarehouse,
    }
}

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;
