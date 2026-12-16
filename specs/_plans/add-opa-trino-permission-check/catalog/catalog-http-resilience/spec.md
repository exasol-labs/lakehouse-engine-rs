<!-- DELTA:CHANGED -->
# Feature: Catalog HTTP Resilience

Every HTTP request that the adapter sends to an Iceberg REST catalog, a Lakekeeper management API, an OPA server, a Unity Catalog, or an OAuth2 token endpoint stops waiting on a server that stays silent and retries a transient failure. A server that hangs therefore cannot block a `createVirtualSchema`, `REFRESH`, `SET PROPERTIES`, or pushdown request indefinitely. An answer that keeps arriving is read to its end, and one brief overload or outage of the server does not fail the request (#448).
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
## Background

* A catalog request is one HTTP request with its retries, of these kinds: the Iceberg REST OAuth2 client-credentials grant, `/v1/config` lookup, namespace and table listings, and `loadTable`, SigV4-signed ones to the AWS Glue Iceberg REST endpoint included; the Lakekeeper batch-check; the OPA decision request; the Unity Catalog OAuth machine-to-machine grant, table listings, get-table load, temporary-credentials request, and Delta Tables API commits load; and, for the export, the Iceberg REST namespace creation, table creation, staged table creation, load with all snapshots, `loadCredentials`, and commit.
* The read timeout is 10 seconds. It is the longest an attempt waits for its answer's headers, counted from the attempt's start with its connection included, and then for each next part of the answer body.
* A transient failure is an attempt that reaches the 10-second connect timeout or the read timeout before its answer's headers arrive, a connection that is refused, reset, or aborted, an HTTP/1.1 or HTTP/2 connection that the peer closes before the answer begins, with or without a TLS `close_notify`, as a proxy does when it reloads or ends an idle keep-alive connection (#538), or an answer with HTTP status 408 (Request Timeout), 429 (Too Many Requests), 502 (Bad Gateway), 503 (Service Unavailable), or 504 (Gateway Timeout). A DNS resolution failure and a TLS failure, one that the TLS library reports, are not transient.
* A request states whether it is safe to repeat. Every request that only reads is safe, the POST-shaped reads included (the OAuth2 grants, the batch-check, the OPA decision request, the temporary-credentials request), and so is any request that reserves nothing. A request that changes catalog state, such as a namespace creation, a table creation, or a commit, is not safe: the client sends it once, and the operation that can check its own outcome decides whether to send it again.
* A retry re-sends the request as signed, except that a request carrying an OAuth2 bearer takes the bearer from the token's holder again before each retry, so a retry never carries an expired token. A token that cannot be renewed ends the retries with the failure already in hand.
<!-- /DELTA:CHANGED -->

## Scenarios

<!-- DELTA:CHANGED -->
### Scenario: Every catalog request kind is bounded and retried

* *GIVEN* an Iceberg REST CONNECTION in OAuth2 mode, an AWS Glue Iceberg REST CONNECTION with `use_sigv4`, an Iceberg REST CONNECTION whose payload sets `permission_check` to `LAKEKEEPER`, one whose payload sets it to `OPA_TRINO`, and a Unity Catalog CONNECTION in OAuth machine-to-machine mode
* *WHEN* each catalog request kind of the Background answers its first attempt with HTTP 503 and its second attempt with a valid answer
* *THEN* each request SHALL succeed at its second attempt, so the enumeration, the pushdown's table loads, the batch-check, the OPA decision requests, and the temporary-credentials request each complete
<!-- /DELTA:CHANGED -->

<!-- DELTA:CHANGED -->
### Scenario: Every catalog request names the engine in its User-Agent

* *GIVEN* any catalog request of the Background
* *WHEN* the adapter sends it
* *THEN* the request SHALL carry the header `User-Agent: lakehouse-engine`, because Databricks' Delta Tables API answers HTTP 400 to a request without one
<!-- /DELTA:CHANGED -->
