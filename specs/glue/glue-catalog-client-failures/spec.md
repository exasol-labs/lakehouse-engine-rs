# Feature: Glue Catalog Client: Failures

Extends `glue/glue-catalog-client` with how a failed Glue call is retried, bounded in time, and worded.

## Background

* The scenarios here share the parent feature's Background.

## Scenarios

### Scenario: A failed Glue call names the operation, the subject, and the cause

* *GIVEN* Glue calls that fail with `400 EntityNotFoundException`, `AccessDeniedException` with HTTP 400 and with HTTP 404, `400 InvalidInputException`, an HTTP 503 without an error code, an elapsed operation timeout, or a request failure, with a service message that echoes the CONNECTION's credentials
* *WHEN* the client classifies each failure and words its error
* *THEN* the client SHALL classify a service error by its service error code, and MUST NOT classify it by the HTTP status
* *AND* the error SHALL name the Glue operation and the database or table it addressed
* *AND* `EntityNotFoundException` SHALL state that the database or table does not exist, another service error SHALL name its code and message, an error without a code SHALL name its HTTP status, and a timeout SHALL name the 30 second deadline
* *AND* no error SHALL contain a credential value

### Scenario: Every Glue call retries within a bounded time

* *GIVEN* the client's Glue configuration
* *WHEN* the client calls Glue
* *THEN* the client SHALL use the SDK's standard retry mode, which backs off exponentially with jitter, with up to 5 attempts per call
* *AND* each call SHALL carry a 30 second operation timeout, retries included, because it runs inside a pushdown

### Scenario: A clock-skew signing failure names the clock

* *GIVEN* a signing-time rejection that persists after the SDK's corrected retries: `RequestTimeTooSkewed`, `RequestExpired`, or an `InvalidSignatureException` whose message starts with `Signature expired` or `Signature not yet current`
* *WHEN* the client classifies the rejection and words its error
* *THEN* the error SHALL state that the Exasol node's clock differs from AWS time
* *AND* that error MUST NOT read as a credential error
* *AND* an `InvalidSignatureException` for a mismatched signature MUST NOT be classified as a clock error
