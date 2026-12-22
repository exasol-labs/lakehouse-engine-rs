# Decisions: add-export-permission-check

## ADR: Permission check in every export writer

**ID:** permission-check-in-every-export-writer
**Plan:** add-export-permission-check
**Status:** Accepted

### Context

The export call generates a `SELECT` that runs the writers, and a user can call a writer directly with a writer spec. The signature of the spec proves that an export generated it for this user, but it stays valid after a grant is revoked.

### Decision

Under the permission check, the export call signs the writer spec and asks Lakekeeper before it creates anything. Each writer verifies the signature and asks Lakekeeper again before it opens the table.

### Options Considered

| Option | Verdict |
|--------|---------|
| Sign the spec, and ask Lakekeeper in the export call and in every writer | ✓ Chosen: a revoked grant stops the writers that start later, and a made-up spec is refused before any request |
| Sign the spec, and ask only in the export call | ✗ Rejected: a user can replay a signed spec after the grant is revoked |
| Store a one-way hash of a secret as the table's export ID | ✗ Rejected: a user who picks the secret in a direct call can create a table and append to it later without `modify` |
