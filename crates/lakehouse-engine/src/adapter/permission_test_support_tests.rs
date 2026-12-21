use super::PolicyFields;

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
