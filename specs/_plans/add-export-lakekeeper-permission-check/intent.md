# Intent: add-export-lakekeeper-permission-check

## Interview

- Q: How should the export writer enforce the check when a user calls `LAKEHOUSE_EXPORT` directly with a forged writer spec, given that a create-mode writer joins any table whose `lakehouse.export-id` matches the spec?
  A: Re-check and sign. Every writer asks Lakekeeper again, and the writer spec carries a signature keyed from the CONNECTION password and bound to the user, so a forged or edited spec is refused while the check is on.
  Rejected: re-check only, with the export-ID gap documented; sign only, with no second question to Lakekeeper.
- Q: When `a` exists and `a.b` does not, which right does an export into `a.b.t` require?
  A: The right on the parent: `create_namespace` on the deepest existing namespace, or on the warehouse when the top level is missing.
  Rejected: always the warehouse-level `create_namespace`, as the issue's table reads.
- Q: Lakekeeper makes the CONNECTION's identity the owner of a table the export creates, so the exporting user may hold no right on it. What should this plan do?
  A: Document it. The export changes no grants, and the docs state which grants the user needs.
  Rejected: write a Lakekeeper grant for the exporting user after the table is created.
- Q: What should an export do through a CONNECTION with `permission_check = 'OPA_TRINO'`?
  A: Keep refusing it before any row is read, with an error stating that the export applies only the `LAKEKEEPER` check. Its policy fields are still validated as the adapter validates them.
  Rejected: OPA support for exports in this plan.

## Directions

- [D1] The signature is a keyed hash under the CONNECTION password, because only the engine's scripts can read it and the export keeps no secret of its own. ADR: yes, criterion 3, search found only `plan-visibility-execution-privilege-split`, which covers the scan scripts, § Interfaces
- [D2] The writer spec carries a signature only while the check is on, so an export through any other CONNECTION generates the same SQL and accepts the same direct calls as today.
- [D3] A user who captures the signed writer spec of their own export can replay it. The writer asks Lakekeeper again, so a replay reaches only a target the user still holds the right on, or a table that export created. The docs state this.
- [D4] An `ALTER CONNECTION` that changes the password while an export runs fails the writers that have not opened the table yet, because their signature no longer matches.
- [D5] A writer asks when it opens the table, not again at its commit, so a grant revoked after that does not stop a running writer. One question per writer bounds the load on Lakekeeper.
- [D6] With a missing namespace level the statement asks only for `create_namespace`, because no `create_table` question can name a namespace that does not exist. The writers ask for `create_table` once it does.
- [D7] The docs name `write` beside `modify` as grants for an append, because the Lakekeeper v0.15.3 model grants `commit` through both, while the issue lists `modify` from v0.13.1.
- [D8] A refusal shows whether the target table exists, because it names `commit` or `create_table`. The virtual schema's table listing already shows that to users the check denies.
- [D9] A refusal in a writer, unlike one in the statement's first call, can leave the namespace the export created and the rows of writers that already committed, because each writer commits on its own. `SINGLE_COMMIT = 'true'` avoids partial rows. The docs state both.
- [D10] The signature assumes that exporting users hold only the script-scoped `ACCESS` grant, because with a wider grant their own scripts can read the CONNECTION password and sign a spec. The docs state this.
- [D11] The export signs under any CONNECTION password, without a rule for one that holds no secret, because the check already needs a CONNECTION identity that holds a Lakekeeper grant.
- [D12] The first call and every writer must read the same current user, and an absent user is refused. The implementation confirms this on a live Exasol before it builds on it.
- [D13] The local append and partition export suites also run, because the change touches the CONNECTION reader and the writer spec of every export.
