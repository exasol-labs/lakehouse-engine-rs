//! The Lakekeeper permission check of one export: who exports, and whether that user holds the
//! right a target needs.

use super::refusal;
use crate::connection::MAPPING_FIELD;
use crate::permission::MappedUser;
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{CatalogSession, ConnectionCreds, ExportRight, lakekeeper_allows_export};

/// The exporting user, present only while the CONNECTION turns the check on.
#[derive(Clone)]
pub(super) struct ExportCheck(pub(super) MappedUser);

impl ExportCheck {
    /// Asks Lakekeeper for `right` and refuses the export without it.
    pub(super) async fn require(
        &self,
        session: &CatalogSession,
        right: ExportRight<'_>,
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let MappedUser {
            user, principal, ..
        } = &self.0;
        if lakekeeper_allows_export(session, principal, right, creds)
            .await
            .map_err(refusal)?
        {
            return Ok(());
        }
        let (action, object) = (right.action(), right.object(&creds.warehouse));
        Err(refusal(format_args!(
            "the Lakekeeper permission check refuses the export: Exasol user '{user}', mapped by \
             '{MAPPING_FIELD}' to the Lakekeeper principal '{principal}', may not write into \
             {object}. Lakekeeper denies {action} on it, or it does not exist. Only a Lakekeeper \
             grant that names the principal '{principal}' lets this user export into it"
        )))
    }
}
