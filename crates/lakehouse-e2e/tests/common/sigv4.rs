//! SigV4 request signing for the few calls a test makes outside a client library.

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, SignableBody, SignableRequest, SigningParams, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;
use std::time::SystemTime;

/// The SigV4 headers for an empty-body `method` request to `url` that sends `headers` too.
pub fn sigv4_headers(
    credentials: Credentials,
    region: &str,
    service: &str,
    method: &str,
    url: &str,
    headers: &[(&str, &str)],
) -> Vec<(String, String)> {
    let identity: Identity = credentials.into();
    let mut settings = SigningSettings::default();
    // Without `x-amz-content-sha256`, Glue computes a different payload hash and returns 403.
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    let params: SigningParams<'_> = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name(service)
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .expect("every SigV4 signing parameter is set")
        .into();
    let parsed = reqwest::Url::parse(url).unwrap_or_else(|e| panic!("parse {url}: {e}"));
    // reqwest adds `host` only on the wire, but SigV4 signs it.
    let host = match parsed.port() {
        Some(port) => format!("{}:{port}", parsed.host_str().unwrap_or_default()),
        None => parsed.host_str().unwrap_or_default().to_string(),
    };
    let signable = SignableRequest::new(
        method,
        url,
        std::iter::once(("host", host.as_str())).chain(headers.iter().copied()),
        SignableBody::Bytes(&[]),
    )
    .expect("a request with ASCII headers is signable");
    let (instructions, _signature) = sign(signable, &params)
        .unwrap_or_else(|e| panic!("SigV4 signing of {method} {url}: {e}"))
        .into_parts();
    instructions
        .headers()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}
