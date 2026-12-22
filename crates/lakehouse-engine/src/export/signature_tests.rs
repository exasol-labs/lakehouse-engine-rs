use super::*;

const PASSWORD: &str = r#"{"client_secret":"s"}"#;
const SPEC: &str = r#"{"table":"ns.t"}"#;

#[test]
fn a_signature_verifies_only_for_its_spec_user_and_password() {
    let signer = SpecSigner::new(PASSWORD, "ALICE");
    let signature = signer.sign(SPEC);

    assert!(signer.verifies(SPEC, &signature));
    assert!(!signer.verifies(r#"{"table":"ns.u"}"#, &signature));
    assert!(!SpecSigner::new(PASSWORD, "BOB").verifies(SPEC, &signature));
    assert!(!SpecSigner::new(r#"{"client_secret":"t"}"#, "ALICE").verifies(SPEC, &signature));
}

#[test]
fn a_signature_that_is_no_full_hex_mac_does_not_verify() {
    let signer = SpecSigner::new(PASSWORD, "ALICE");
    let signature = signer.sign(SPEC);

    for made_up in ["", "zz", "00ff", &signature[..62]] {
        assert!(!signer.verifies(SPEC, made_up), "{made_up:?}");
    }
}

#[test]
fn moving_text_between_the_user_and_the_spec_changes_the_signature() {
    let signature = SpecSigner::new(PASSWORD, "A").sign("Bc");

    assert_ne!(SpecSigner::new(PASSWORD, "AB").sign("c"), signature);
}
