//! The permission fields of a Lakekeeper and an OPA policy, the principal of a
//! template, and the text of a user error.

use super::{PolicyFields, UserMapping};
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

pub(crate) fn user_error<T>(result: Result<T, UdfError>) -> String {
    match result {
        Err(UdfError::User(message)) => message,
        Err(other) => panic!("expected a user error, got {other:?}"),
        Ok(_) => panic!("expected an error"),
    }
}

pub(crate) fn principal(template: &str, user: &str) -> Result<String, String> {
    UserMapping::compile(template).unwrap().principal_for(user)
}
