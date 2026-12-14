# Feature: Lakekeeper User Mapping

With the Lakekeeper permission check on (`access-control/lakekeeper-permission-check`), the CONNECTION payload's `user_mapping` template maps the querying Exasol user to the Lakekeeper principal that every check of the request names.

## Background

* `user_mapping` is a template. Its one variable, `user`, holds the querying user's name exactly as Exasol reports it, which is uppercase for an undelimited name. The template's output, without leading and trailing whitespace, is the Lakekeeper user id. The adapter assumes no id format.
* A template may use conditions, lookup tables, filters, and tests, and may span several indented lines, written as `\n` escapes inside the JSON payload. It cannot include other templates. A lookup of a missing value fails the query instead of yielding a partial id, and a template that runs too long is refused.
* A mapped id is refused when it is empty or holds a whitespace or control character.

## Scenarios

### Scenario: user_mapping maps the querying user to a principal

* *GIVEN* a virtual schema with the check on
* *WHEN* the current user is `ALICE_COOPER` under `oidc~{{ user|lower|replace("_", ".") }}@corp.net`, or `BOB_EXT` or `ETL_SVC` under a template that spans several indented lines:
  ```
  {% if user == "ETL_SVC" %}
    oidc~6f1c0d2e-58b4-4c39-9a8f-2b1e7d4c0a91
  {% elif user is endingwith("_EXT") %}
    oidc~{{ user[:-4]|lower }}@partner.com
  {% else %}
    oidc~{{ user|lower }}@corp.net
  {% endif %}
  ```
* *THEN* every check of the request SHALL name `oidc~alice.cooper@corp.net`, `oidc~bob@partner.com`, or `oidc~6f1c0d2e-58b4-4c39-9a8f-2b1e7d4c0a91` respectively, so no check runs as the CONNECTION's own identity
* *AND* the adapter SHALL take the principal from `user_mapping` alone, and MUST NOT derive it from the scope user, from another request field, or from a Lakekeeper user search

### Scenario: A user that user_mapping cannot map is refused before any request

* *GIVEN* a virtual schema with the check on and a `user_mapping` that compiles
* *WHEN* a pushdown request arrives whose current user is absent or empty, whose template fails to run, or whose mapped id Background rejects, such as `CAROL` under `{% set ids = {"ALICE": "a.smith"} %}oidc~{{ ids[user] }}@corp.net`, or the delimited user `ALICE SMITH` under `oidc~{{ user }}@corp.net`
* *THEN* the adapter SHALL refuse the query without contacting AWS STS, the catalog, or the management API
* *AND* the error SHALL name the user, or state that the request names none, and SHALL state why `user_mapping` cannot map it

### Scenario: The adapter trusts the template author and evaluates no user name as template text

* *GIVEN* a virtual schema with the check on
* *WHEN* `user_mapping` is `oidc~{% if user is startingwith("BI_") %}svc-reporting{% else %}{{ user|lower }}{% endif %}@corp.net` and the current user is `BI_TABLEAU` or `BI_POWERBI`
* *THEN* every check of both requests SHALL name the one principal `oidc~svc-reporting@corp.net`, because the adapter checks neither the uniqueness nor the ownership of a principal
* *AND* under `oidc~{{ user }}@corp.net`, the delimited user `{{7*7}}` SHALL get the principal `oidc~{{7*7}}@corp.net`, and the delimited user `A"B\C` SHALL get the principal `oidc~A"B\C@corp.net` exactly, so no user name changes the template, the request, or another user's principal
