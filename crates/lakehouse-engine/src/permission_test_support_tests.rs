//! The permission fields of a valid CONNECTION payload per policy, and their parsed settings.

use super::{PermissionSettings, PolicyFields};
use exasol_udf_sdk::error::UdfError;

const OPA_URI: &str = "http://opa:8181/v1/data/trino/allow";

pub(crate) fn lakekeeper(mapping: &str) -> PolicyFields<'_> {
    PolicyFields {
        permission_check: Some("LAKEKEEPER"),
        user_mapping: Some(mapping),
        ..PolicyFields::default()
    }
}

pub(crate) fn opa(mapping: &str) -> PolicyFields<'_> {
    PolicyFields {
        permission_check: Some("OPA_TRINO"),
        opa_policy_uri: Some(OPA_URI),
        ..lakekeeper(mapping)
    }
}

pub(crate) fn parsed(fields: PolicyFields<'_>) -> PermissionSettings {
    PermissionSettings::parse(fields).expect("valid fields")
}

pub(crate) fn user_error<T>(result: Result<T, UdfError>) -> String {
    match result {
        Err(UdfError::User(message)) => message,
        Err(other) => panic!("expected a user error, got {other:?}"),
        Ok(_) => panic!("expected an error"),
    }
}
