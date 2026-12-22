# Intent: add-export-permission-check

## Interview

- Q: The issue names only `permission_check = 'LAKEKEEPER'`, and the export refuses `OPA_TRINO` today. What should an export through an `OPA_TRINO` CONNECTION do after this change?
  A: Keep refusing it: it fails before any row is read, with an error that says the export applies only the `LAKEKEEPER` check. Invalid OPA fields get the adapter's own errors first.
  Rejected: apply the OPA policy too, by asking Trino's write questions.
- Q: When `TABLE_NAME` is `a.b.t`, `a` exists, and `b` is missing, which object should the export ask about, the warehouse or `a`?
  A: The nearest existing parent: `create_namespace` on namespace `a`, and on the warehouse only when no level exists.
  Rejected: always the warehouse, as the issue's table states literally.
- Q: A create-mode writer takes over an existing table whose `lakehouse.export-id` equals the ID in its writer spec, so a user with only `create` who knows that ID could append without `modify`. How should the plan close this?
  A: Make the ID a one-way hash: the writer spec carries a random secret, and the table stores only its hash as `lakehouse.export-id`.
  Rejected: require `commit` when taking over a table; document the gap only.
- Q: A Lakekeeper namespace `create` grant does not include `modify` on the tables inside, and the CONNECTION's identity owns each table the export creates. So a user with only `create` exports into a new table once, and a second export into it is refused. Is that acceptable?
  A: Accept and document it: the docs say to grant `modify` on the namespace to users who also append.
  Rejected: require `modify` to create too; grant `modify` to the principal after creating the table.
- Q: The review found that a user with only `create` can call the writer directly with a secret they picked, create a table, and later append to it without `modify`, so the hash leaves a gap. How should the plan handle this?
  A: Sign the writer spec instead of hashing the ID: the export call signs the spec with a key derived from the CONNECTION password, and writers refuse a spec without a valid signature. Each writer still asks Lakekeeper. This replaces the hash answer above.
  Rejected: keep the hash and refuse to take over a table with foreign snapshots; keep the hash and document the gap.

## Directions

- [D1] Every writer asks Lakekeeper again although its spec is signed; a signature alone would let a user replay a spec after the grant is revoked. ADR: yes, criterion 4, no ADR covers the export's permission check, § Data Flow
- [D2] The policy parsing and the user mapping move out of the adapter into a module that the adapter and the export both use; one owner is what makes both refuse the same payloads.
- [D3] A payload the export accepted before, such as `"user_mapping": 42` without `permission_check`, is refused; the issue asks for the adapter's refusals.
- [D4] A denial names the missing action, so an exporting user can tell whether a table exists; the issue asks for the action, and the docs state the consequence.
- [D5] A grant revoked while the writers run refuses the writers that open the table later, and commits of earlier writers stay; the export has no final commit.
- [D6] The recorded `batch-check` fixtures gain one exchange per new action; request and answer shapes stay checked against a live Lakekeeper.
- [D7] The signature covers the exporting user, so another user cannot use the spec. A user who can read their own generated SELECT can replay it and append without `modify` to the table that export created, while they hold `create`; the docs state this limit.
- [D8] Specs are signed only while the check is on, so an export through a CONNECTION without `permission_check` and its writer spec stay as they are.
- [D9] A user with only `create` cannot rerun a failed parallel export into the table it left behind: the rerun is an append and needs `modify`. `SINGLE_COMMIT` avoids this, because its failure leaves no table.
