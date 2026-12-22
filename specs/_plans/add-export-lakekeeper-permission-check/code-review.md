# Code Review Findings: add-export-lakekeeper-permission-check

## Summary
- Files reviewed: 38
- Total findings: 4

No finding is a correctness or security defect. The filtered unit tests (`cargo test --workspace --lib -- permission export lakekeeper`) pass and `cargo fmt --check` is clean. This review ran no E2E test and no clippy.

## Findings

### crates/lakehouse-engine/src/export/check.rs

#### [REINVENTED_LIBRARY] The signature comparison is hand-written, though an installed crate offers a verified MAC
- Location: lines 55-94, `sign`, `verifies`, and `signature`
- Issue: `verifies` compares the bytes with its own XOR fold, and nothing stops the compiler from optimizing that into an early exit. `signature` uses HKDF's `info` input as the message of a MAC. `hkdf` 0.12, already a direct dependency, re-exports `hmac`, whose `Mac::verify_slice` compares in constant time. No new dependency is needed.
- Fix: In `check.rs`, import `hkdf::hmac::{Hmac, Mac}`. In `ExportCheck::new`, derive a 32-byte key with `Hkdf::<Sha256>::new(None, password).expand(SIGNATURE_INFO, &mut key)` and store it as `key: [u8; 32]`. Replace `signature` with a private `mac(&self, spec: &str) -> Hmac<Sha256>` that calls `Hmac::<Sha256>::new_from_slice(&self.key)` and updates it with the user's length, the user, the spec's length, and the spec, as today. Let `sign` return `hex::encode(self.mac(spec).finalize().into_bytes())`, and let `verifies` return `hex::decode(signature).is_ok_and(|given| self.mac(spec).verify_slice(&given).is_ok())`. Keep `a_signature_holds_only_for_its_user_password_and_unchanged_spec` unchanged.

### crates/lakehouse-engine/src/adapter/permission.rs

#### [DUPLICATE_TYPE] PermissionGate repeats the three fields of MappedUser
- Location: lines 43-50 and 81-86
- Issue: `PermissionGate { user, principal, policy }` has the same fields and meaning as the new `crate::permission::MappedUser`, and `check_for` copies them one by one. A field added to the mapped user needs an edit in both types and in the copy.
- Fix: In `adapter/permission.rs`, change `PermissionGate` to hold one private field `mapped: MappedUser` and import `MappedUser` from `crate::permission`. In `check_for`, build it as `PermissionGate { mapped }`. In the `impl PermissionGate` methods, read `self.mapped.user`, `self.mapped.principal`, and `self.mapped.policy`. Change no error text and no test assertion.

### crates/lakehouse-e2e/tests/common/lakekeeper_authz.rs

#### [DUPLICATE_TEST_HELPER] namespace_segment is a second copy of the namespace path encoding
- Location: lines 568-571
- Issue: `table_metadata` in `crates/lakehouse-e2e/tests/common/lakekeeper.rs` (line 499) already encodes a dotted namespace with `replace('.', "%1F")`. `specs/testing.md` § Test code requires the change that writes the second copy of a helper to extract it.
- Fix: Move `namespace_segment` with its doc comment to `crates/lakehouse-e2e/tests/common/lakekeeper.rs` as `pub fn`. Call it in `table_metadata` in place of line 499, and delete the comment above that line. Import it in `lakekeeper_authz.rs` through the existing `use super::lakekeeper::{...}`.

### docs/export.md

#### [STALE_DOC] "How an export runs" omits the permission check
- Location: § How an export runs, steps 1 and 2
- Issue: Step 1 lists what the export does before it reads a row and goes from the table lookup straight to creating the namespace levels. Step 2 lists what a writer does when it opens the table. With `"permission_check": "LAKEKEEPER"`, the export asks Lakekeeper between the lookup and the creation, and each writer asks again before it opens the table. A reader of this section cannot tell that a denied export creates no namespace.
- Fix: In `docs/export.md` § How an export runs, step 1, insert after the sentence that ends "create the table or append to it.": "Through a CONNECTION with `"permission_check": "LAKEKEEPER"`, it then asks Lakekeeper whether the exporting user may write into the target, and a refusal creates nothing (see [Permission check](#permission-check))." In step 2, insert after "Each opens the table at its first row.": "Under the permission check, each asks Lakekeeper again first."
