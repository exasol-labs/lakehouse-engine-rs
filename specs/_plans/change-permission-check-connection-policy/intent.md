# Intent: change-permission-check-connection-policy

## Interview

- Q: Special handling for the old property names? → A: None, the generic unknown-property error like any unknown name
- Q: Traces of the old properties after implementation? → A: None anywhere, no narration, as if they never existed
- Q: Export through a CONNECTION that sets `permission_check`? → A: Refuse the export
- Q: Which CONNECTION readers refuse unknown fields? → A: Adapter and export; the scan UDF stays derivation-only
- Q: Unknown-field error form? → A: Like property names: exact match, did-you-mean, no values
- Q: Split into unknown-field refusal and policy move? → A: One plan

## Directions

- [D1] A `permission_check` or `user_mapping` value that is not a JSON string is refused; policy must never be dropped silently, while the other fields keep today's typing.
- [D2] The export refuses any non-empty `permission_check`, valid or not, and never reads `user_mapping`; it enforces nothing, so the value does not matter.
- [D3] A pushdown reads the policy with the CONNECTION once per statement per virtual schema, held in the statement state; a CONNECTION cannot change within one statement.
- [D4] A pushdown maps the user right after the CONNECTION read, before STS role assumption or any catalog request, so a refused user still costs no request.
- [D5] The field-name check runs before every other CONNECTION check, as the property-name check does, so a misspelled field is reported instead of the missing field it causes.
- [D6] The policy fields stay off `ConnectionCreds`, which reaches the catalog crate and the scan path; the engine's CONNECTION parse returns them beside it, and `adapter/permission.rs` stays the only template reader.
- [D7] The plan assumes a CONNECTION password holds a `user_mapping` as large as a property value did; implementation measures the longest `IDENTIFIED BY` on the Docker Exasol and documents the limit in `docs/security.md` if a 5,000-entry lookup template does not fit.
