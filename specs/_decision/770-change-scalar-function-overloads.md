# Decisions: change-scalar-function-overloads

## ADR: Scalar functions declare overloads by argument type

**ID:** scalar-function-overloads
**Plan:** change-scalar-function-overloads
**Status:** Accepted
**Supersedes:** typed-pass-infers-exasol-types

### Context

The result type and the correct scan computation of many scalar functions depend on their argument types, such as `ABS` over an 8-bit integer, a BOOLEAN, or a DOUBLE. One result rule and one scan form per function cannot express that, and a call over an argument type no branch handles runs in the scan anyway.

### Decision

A scalar function whose scan computation depends on its argument types declares overloads, each with argument types, a result rule, and a scan form or the reason Exasol computes the call. The typed pass resolves the first overload that takes a call's argument types, which gives the call both its type and its scan form, and a call that matches none runs in Exasol. A rule still returns an exact Exasol type only after a live check confirms it, and a kind otherwise.

### Consequences

- A new type-dependent function, or a new argument type for one, adds overloads, not a branch in the scan translator.
- A call over an argument type the table does not list runs in Exasol, so an unhandled type costs pushdown, not correctness.
- A rule whose result differs between Exasol versions derives no exact type.
