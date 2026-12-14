# Feature: Catalog HTTP Resilience

Every HTTP request that the adapter sends to an Iceberg REST catalog, a Lakekeeper management API, a Unity Catalog, or an OAuth2 token endpoint stops waiting on a catalog that stays silent and retries a transient failure. A catalog that hangs therefore cannot block a `createVirtualSchema`, `REFRESH`, `SET PROPERTIES`, or pushdown request indefinitely. An answer that keeps arriving is read to its end, and one brief overload or outage of the catalog does not fail the request (#448).

## Background

* A catalog request is one HTTP request with its retries, of these kinds: the Iceberg REST OAuth2 client-credentials grant, `/v1/config` lookup, namespace and table listings, and `loadTable`, SigV4-signed ones to the AWS Glue Iceberg REST endpoint included; the Lakekeeper batch-check; and the Unity Catalog OAuth machine-to-machine grant, table listings, get-table load, temporary-credentials request, and Delta Tables API commits load; and, for the export, the Iceberg REST namespace creation, table creation, staged table creation, load with all snapshots, `loadCredentials`, and commit.
* The read timeout is 10 seconds. It is the longest an attempt waits for its answer's headers, counted from the attempt's start with its connection included, and then for each next part of the answer body.
* A transient failure is an attempt that reaches the 10-second connect timeout or the read timeout before its answer's headers arrive, a connection that is refused, reset, or aborted, an HTTP/1.1 or HTTP/2 connection that the peer closes before the answer begins, with or without a TLS `close_notify`, as a proxy does when it reloads or ends an idle keep-alive connection (#538), or an answer with HTTP status 408 (Request Timeout), 429 (Too Many Requests), 502 (Bad Gateway), 503 (Service Unavailable), or 504 (Gateway Timeout).
* Every catalog request carries the header `User-Agent: lakehouse-engine`, because Databricks' Delta Tables API answers HTTP 400 to a request without one.
* A DNS resolution failure and a TLS failure, one that the TLS library reports, are not transient.
* RFC 9110 § 10.2.3: `Retry-After = HTTP-date / delay-seconds`.
* A request states whether it is safe to repeat. Every request that only reads is safe, the POST-shaped reads included (the OAuth2 grants, the batch-check, the temporary-credentials request), and so is any request that reserves nothing. A request that changes catalog state, such as a namespace creation, a table creation, or a commit, is not safe: the client sends it once, and the operation that can check its own outcome decides whether to send it again.
* A retry re-sends the request as signed, except that a request carrying an OAuth2 bearer takes the bearer from the token's holder again before each retry, so a retry never carries an expired token. A token that cannot be renewed ends the retries with the failure already in hand.

## Scenarios

### Scenario: A catalog that stays silent fails the request within 30 seconds

* *GIVEN* a catalog request to a catalog that accepts the connection and never answers, or to an address that never completes a connection
* *WHEN* the adapter sends the request
* *THEN* each connection attempt SHALL end after at most 10 seconds, and each attempt SHALL end when its read timeout passes without the answer's headers
* *AND* the adapter SHALL retry each such attempt as a transient failure, so a catalog that answers a later attempt succeeds
* *AND* the request SHALL fail no later than 30 seconds after its first attempt started, its retries and waits included, with the error of its last attempt

### Scenario: An answer body is read for as long as it keeps arriving

* *GIVEN* a catalog request whose answer's headers arrive within the read timeout
* *WHEN* the adapter reads the answer body
* *THEN* the adapter SHALL read the whole body while each next part arrives within the read timeout, also when the read ends more than 30 seconds after the first attempt started
* *AND* a body whose next part does not arrive within the read timeout SHALL fail the request at once, without a retry, with an error that states the answer's HTTP status and the timeout

### Scenario: A transient failure is retried with exponential backoff and jitter

* *GIVEN* a catalog request whose first attempts end in a transient failure without a `Retry-After` header, and whose next attempt answers HTTP 200
* *WHEN* the adapter sends the request
* *THEN* the adapter SHALL send the request again after each transient failure, with at most 5 attempts in total, unless its wait leaves no time for an attempt
* *AND* the wait before retry n SHALL be at least 125 × 2^(n−1) milliseconds and at most 250 × 2^(n−1) milliseconds, chosen at random within that range
* *AND* each attempt SHALL carry the method, URL, headers, and body of the first attempt
* *AND* the request SHALL succeed with the HTTP 200 answer, as if the catalog had answered the first attempt

### Scenario: Retry-After sets the wait, and a wait that leaves no time for an attempt ends the retries

* *GIVEN* a catalog request whose answer has a transient HTTP status and carries `Retry-After` as delay-seconds, such as `1`, or as an IMF-fixdate HTTP-date, such as `Sun, 06 Nov 1994 08:49:37 GMT`
* *WHEN* the adapter decides when to send the request again
* *THEN* the adapter SHALL wait the time the header states instead of its backoff wait, and an IMF-fixdate in the past SHALL mean no wait
* *AND* a `Retry-After` value that is neither delay-seconds nor an IMF-fixdate SHALL be ignored, and the backoff wait SHALL apply
* *AND* an HTTP-date in the obsolete RFC 850 form, such as `Sunday, 06-Nov-94 08:49:37 GMT`, or the asctime form, such as `Sun Nov  6 08:49:37 1994`, SHALL be ignored the same way, and the backoff wait SHALL apply, a scoped deviation from RFC 9110 § 5.6.7, which states that a recipient parsing a timestamp in an HTTP field "MUST accept all three HTTP-date formats"
* *AND* when a wait, the stated one or the backoff wait, would leave less of the request's 30 seconds than the read timeout, the adapter MUST NOT wait and SHALL fail the request at once with the answer or error it holds, because the next attempt could wait for its answer past the 30 seconds

### Scenario: A failure that is not transient fails the request at the first attempt

* *GIVEN* a catalog request whose first attempt answers an HTTP status that is not transient, or fails with a DNS resolution failure, such as for a host name under `.invalid`, with a TLS failure, such as an `https://` request to a server that answers in plain HTTP, or with another transport error that is not transient
* *WHEN* the adapter sends the request
* *THEN* the adapter SHALL make exactly one attempt
* *AND* the adapter SHALL hand that answer or error to the caller's own handling unchanged, so the caller decides, for example, that an HTTP 404 is a skipped table or an error
* *AND* a DNS or TLS failure SHALL keep the error text of a single attempt, including the `dns error` cause or the statement that the server did not answer with TLS

### Scenario: Retries that run out fail with the last failure

* *GIVEN* a catalog request whose every attempt answers HTTP 503 with a body that echoes a CONNECTION credential, or fails with a refused connection
* *WHEN* the adapter sends the request
* *THEN* the adapter SHALL make exactly 5 attempts
* *AND* the request SHALL then fail with the error that a single answer or connection failure of the same kind produces: the HTTP status and the redacted body of the last answer, or every cause that the HTTP client reports for the last connection failure
* *AND* the error MUST NOT contain the echoed credential

### Scenario: Every catalog request kind is bounded and retried

* *GIVEN* an Iceberg REST CONNECTION in OAuth2 mode, an AWS Glue Iceberg REST CONNECTION with `use_sigv4`, an Iceberg REST CONNECTION whose payload sets `permission_check` to `LAKEKEEPER`, and a Unity Catalog CONNECTION in OAuth machine-to-machine mode
* *WHEN* each catalog request kind of the Background answers its first attempt with HTTP 503 and its second attempt with a valid answer
* *THEN* each request SHALL succeed at its second attempt, so the enumeration, the pushdown's table loads, the batch-check, and the temporary-credentials request each complete

### Scenario: A request that changes catalog state is sent once after a transient failure

* *GIVEN* a catalog that answers a commit, a table creation, or a namespace creation with HTTP 504 and would answer a second attempt with a valid answer
* *WHEN* the client sends that request
* *THEN* the client SHALL send it once and return the failure, without a second attempt
* *AND* a request that is safe to repeat and gets the same answer SHALL still succeed at its second attempt

### Scenario: Every catalog request names the engine in its User-Agent

* *GIVEN* any catalog request of the Background
* *WHEN* the adapter sends it
* *THEN* the request SHALL carry the header `User-Agent: lakehouse-engine`
