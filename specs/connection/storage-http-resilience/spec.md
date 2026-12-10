# Feature: Storage HTTP Resilience

No object-store request of `LAKEHOUSE_ADAPTER`, `LAKEHOUSE_SCAN`, and `LAKEHOUSE_EXPORT` has a limit on its whole duration, and a download is cancelled only when it stalls. A download that keeps receiving data over a slow link, such as a busy forward proxy, completes however long it takes (#734).

## Background

* A storage request is one request to S3-compatible storage or ADLS Gen2 with its retries: a listing, a read of a table file, Iceberg metadata or manifest file, Delta log file, or delete file, and a write of the export.
* A storage request has no limit on its whole duration. It waits at most 10 seconds for its answer's headers and then for each next part of the answer body. An export write instead waits at most 2 minutes from the start of sending its body until its answer's headers, because an export part is up to 5 MiB.
* A storage request that reaches one of these waits, or is refused, reset, or answered with HTTP 408, 429, or 5xx, is retried up to 10 times while no more than 10 minutes have passed since its first attempt. A retried download resumes at its first byte not yet received.
* No virtual schema property or CONNECTION field changes these limits.

## Scenarios

### Scenario: Storage client options end a request only on a stall

* *GIVEN* the client options that every object-store client of the engine is built from
* *WHEN* the read and the export-write options are built
* *THEN* neither SHALL set a limit on the whole request
* *AND* the read options SHALL set a read timeout of 10 seconds and the export-write options one of 2 minutes
* *AND* the retry settings SHALL allow 10 retries within 10 minutes of the first attempt
