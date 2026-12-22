//! The Lakekeeper permission check of one export: who exports, whether that user holds the right a
//! target needs, and the signature that binds a writer spec to the user and the CONNECTION.

use super::refusal;
use crate::connection::MAPPING_FIELD;
use crate::permission::MappedUser;
use exasol_udf_sdk::error::UdfError;
use hkdf::Hkdf;
use hkdf::hmac::{Hmac, Mac};
use lakehouse_catalog::{CatalogSession, ConnectionCreds, ExportRight, lakekeeper_allows_export};
use sha2::Sha256;

/// Unlike the label of every other key derived from the CONNECTION password.
const SIGNATURE_INFO: &[u8] = b"lakehouse-engine export writer-spec signature v1";

/// Present only while the CONNECTION turns the check on.
#[derive(Clone)]
pub(super) struct ExportCheck {
    mapped: MappedUser,
    key: [u8; 32],
}

impl ExportCheck {
    pub(super) fn new(mapped: MappedUser, connection_password: &str) -> Self {
        let mut key = [0; 32];
        Hkdf::<Sha256>::new(None, connection_password.as_bytes())
            .expand(SIGNATURE_INFO, &mut key)
            .expect("32 bytes is far within HKDF-SHA256's 8160-byte output limit");
        Self { mapped, key }
    }

    /// Asks Lakekeeper for `right` and refuses the export without it.
    pub(super) async fn require(
        &self,
        session: &CatalogSession,
        right: ExportRight<'_>,
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let MappedUser {
            user, principal, ..
        } = &self.mapped;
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

    /// The signature of `spec` for this user, in hex.
    pub(super) fn sign(&self, spec: &str) -> String {
        hex::encode(self.mac(spec).finalize().into_bytes())
    }

    /// Whether `signature` is this user's for `spec`, compared in constant time.
    pub(super) fn verifies(&self, spec: &str, signature: &str) -> bool {
        hex::decode(signature).is_ok_and(|given| self.mac(spec).verify_slice(&given).is_ok())
    }

    /// Each part carries its length, so no two pairs of user and spec sign the same bytes.
    fn mac(&self, spec: &str) -> Hmac<Sha256> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.key)
            .expect("HMAC takes a key of any length");
        for part in [&self.mapped.user, spec] {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part.as_bytes());
        }
        mac
    }
}
