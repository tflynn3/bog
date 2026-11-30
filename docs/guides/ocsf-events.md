# Search OCSF events

Bog projects supported raw lines into indexed OCSF events at ingest and during index recovery. The ingest timestamp determines event order, with append order breaking ties. Each result is NDJSON containing `ts`, the original `line`, and an `event` object. Unsupported or malformed lines remain searchable through `/query`.

## Supported projections

| Input | Class | Mapped fields |
| --- | --- | --- |
| Linux audit `USER_CMD` | Process Activity `1007` | Launch `activity_id=1`, `process.cmd_line`, actor UID, outcome and source IP when available |
| Linux audit `ADD_USER`, `DEL_USER` | Account Change `3001` | Create `activity_id=1` or delete `activity_id=6`, target UID and name, actor UID, outcome and source IP when available |
| Traditional syslog OpenSSH accepted or failed password or public-key sign-in | Authentication `3002` | User, outcome and source IP |
| Common Log Format request | HTTP Activity `4002` | Method, path, response code and source IP |

Audit `auid` supplies `actor.user.uid`; `id` and `acct` supply the target user. Audit `res=success` maps to `status_id=1`, and `res=failed` or `res=failure` to `2`. A `USER_CMD` requires a nonempty quoted command or hexadecimal command decoded as UTF-8. Optional missing fields are omitted. SSH and HTTP lines must have a valid source address. HTTP paths omit the query string and preserve percent escapes.

For other formats, configure [local OCSF mappings](ocsf-mappings.md). Built-in projections take precedence over local rules.

## Query and filter

`GET /events` requires RFC3339 `start`, `end`, and one `class_uid`. The interval is half-open, and `limit` defaults to 500 and accepts 1–1000. All supplied predicates must match exactly; text comparisons are case-sensitive. Use URL encoding for values:

```sh
curl --get 'http://127.0.0.1:8080/events' \
  --data-urlencode 'start=2026-01-02T00:00:00Z' \
  --data-urlencode 'end=2026-01-03T00:00:00Z' \
  --data-urlencode 'class_uid=1007' \
  --data-urlencode 'actor.user.uid=1000' \
  --data-urlencode 'src_endpoint.ip=2001:db8::7' \
  --data-urlencode 'limit=10'
```

This returns matching audit process events if they were ingested in that interval. For account changes use `class_uid=3001` with optional `activity_id`, `actor.user.uid`, `user.uid`, `user.name`, and `status_id`. Process searches accept `activity_id`, `actor.user.uid`, `process.cmd_line`, and `status_id`. Authentication accepts `user.name` and `status_id`; HTTP Activity accepts `http_request.url.path` and `http_response.code` (100–599). `src_endpoint.ip` applies to every class and accepts one bare IPv4 or IPv6 address; equivalent spellings are normalized. CIDR ranges, ports, zones, empty values, repeated parameters, and filters for another class return 400. Events without an address do not match an IP filter.

The event endpoint returns one bounded response and has no cursor. It shares query admission, work and response limits; a 503 is not an empty result. If the event index is recovering, raw search remains available. The [browser UI](../../README.md#browser-ui) exposes the same event classes and applicable filters. See [query admission](../query-admission.md) and [response limits](../query-response-limits.md) for operational limits.
