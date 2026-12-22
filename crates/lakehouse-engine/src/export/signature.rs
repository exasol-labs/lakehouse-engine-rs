//! The signature of a writer spec, which proves that the export generated the spec for the user
//! who runs it. A `SELECT` can call the writer with any first argument, so under the permission
//! check a writer runs no other spec.

use hkdf::Hkdf;
use hkdf::hmac::{Hmac, Mac};
use sha2::Sha256;

/// Its own label, so the key never equals the sealed-storage key of the same CONNECTION.
const SIGNATURE_INFO: &[u8] = b"lakehouse-engine export writer-spec signature v1";

/// Signs and verifies the writer specs of one exporting user under one CONNECTION password. It
/// has no `Debug`, because it holds the key.
#[derive(Clone)]
pub(super) struct SpecSigner {
    key: [u8; 32],
    user: String,
}

impl SpecSigner {
    /// No salt: the export call and each writer derive the same key without shared state.
    pub(super) fn new(password: &str, user: &str) -> Self {
        let mut key = [0u8; 32];
        Hkdf::<Sha256>::new(None, password.as_bytes())
            .expand(SIGNATURE_INFO, &mut key)
            .expect("32 bytes is far within HKDF-SHA256's 8160-byte output limit");
        Self {
            key,
            user: user.to_string(),
        }
    }

    /// The signature of `spec`, a writer spec without its signature, in hex.
    pub(super) fn sign(&self, spec: &str) -> String {
        hex::encode(self.mac(spec).finalize().into_bytes())
    }

    /// Whether `signature` is this user's signature of `spec`, compared in constant time.
    pub(super) fn verifies(&self, spec: &str, signature: &str) -> bool {
        hex::decode(signature).is_ok_and(|bytes| self.mac(spec).verify_slice(&bytes).is_ok())
    }

    /// The user and the spec go in as one JSON array, so no two pairs share an encoding.
    fn mac(&self, spec: &str) -> Hmac<Sha256> {
        let signed = serde_json::json!([self.user, spec]).to_string();
        <Hmac<Sha256> as Mac>::new_from_slice(&self.key)
            .expect("HMAC takes a key of any length")
            .chain_update(signed.as_bytes())
    }
}

#[cfg(test)]
#[path = "signature_tests.rs"]
mod tests;
