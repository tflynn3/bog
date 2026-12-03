# HTTP and OCSF query API

This guide describes standalone routes. For authenticated project routes, see [shared mode](shared-mode.md).

## Ingest

`POST /ingest` accepts up to 4 MiB of UTF-8 NDJSON. Each nonblank object must contain exactly one string `ts` and one string `line`; timestamps are RFC3339 with an explicit zone and at most nine fractional digits. The whole batch is validated before writing. Invalid or empty batches return 400, oversized batches 413, and capacity or confirmed disk-full failures 503. An uncertain commit terminates the process; a lost response can leave the outcome unknown, and retries can duplicate rows. See [ingest and retries](ingest.md) for concurrent commits and client recovery; the [keyed retry design](../ingest-retries.md) is not yet integrated into production ingest.

## Raw and request searches

`GET /query` requires RFC3339 `start` and `end` and accepts a case-sensitive literal `contains` and a `limit` (default 500, 1–1000). The half-open interval is `[start,end)`. Results are NDJSON ordered by timestamp and append order, including duplicates. Add `page=1` to start a snapshot walk and send each `Bog-Next-Cursor` as `cursor` with the same bounds and filter until the header is absent. Cursors are process-local. An invalid or mismatched cursor returns 400, and an expired capture returns 410. A byte-limited ordinary query can be short without a cursor, so use pagination for a complete walk. See the [pagination walkthrough](../examples/pagination/README.md), [response limits](../query-response-limits.md), and [query admission](../query-admission.md).

`GET /query/requests` searches a single captured view for an exact `service` and `request_id` on the same raw line. It returns an ordered, bounded NDJSON prefix without a continuation cursor. See [request search](request-search.md) for supported line formats, examples, and limits.

For rare incident markers such as `!`, `E7`, `E1234`, or the longer code `E1234567`, raw search can skip checkpoint ranges and committed WAL frames that cannot contain a nonempty literal. Eight- and nine-byte probes can prune longer codes when shorter fragments are common; retained raw-page seeking also helps narrow time windows. This includes newly acknowledged rows that have not yet reached a checkpoint. Exact matching still decides the result; unavailable summaries fall back to scanning. See [raw search guidance](raw-search.md) for examples and limits.

Use `DELETE /query?cursor=TOKEN` when you finish or abandon a walk. Supply any cursor from that walk, including the one used to request its final page. Retirement uses only the cursor and returns an empty 204, including on repeats. Missing, malformed, or foreign cursors return 400 with `invalid cursor\n`, even when the request includes search bounds. After retirement, new continuations with the original bounds and filter return 410 with `query capture expired\n` and no next cursor. Requests already using the capture can finish before its slot becomes available.

For a step-by-step walk and retirement request, see [query captures](query-captures.md). Keep continuations on the issuing process; after a restart, begin a new walk.

When all capture slots are occupied, new paginated walks and event searches can return 503 `query capacity exhausted`. An ordinary raw query without `page` or `cursor` does not consume a retained capture slot and can still run, subject to concurrent query, scan, response and work limits. Retire unused walks to free capacity; see [query admission](../query-admission.md).

## OCSF events

`GET /events` requires `start`, `end`, and `class_uid`; its optional `limit` has the same range. Filters are exact and case-sensitive, and all supplied filters must match.

| `class_uid` | Supported input | Optional filters |
| --- | --- | --- |
| `1007` | Linux audit `USER_CMD` | `activity_id` (1), `actor.user.uid`, `process.cmd_line`, `status_id` |
| `3001` | Linux audit `ADD_USER` and `DEL_USER` | `activity_id` (1 create, 6 delete), `actor.user.uid`, `user.uid`, `user.name`, `status_id` |
| `3002` | OpenSSH password and public-key sign-ins in traditional syslog | `user.name`, `status_id` |
| `4002` | Web requests in Common Log Format | `http_request.url.path`, `http_response.code` (100–599) |

```sh
curl 'http://127.0.0.1:8080/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z&class_uid=3002&user.name=ana&status_id=2&limit=10'
```

All classes also accept `src_endpoint.ip`, a single bare IPv4 or IPv6 address compared in canonical form. `status_id` is 1 for success and 2 for failure. Event rows include the original line and mapped `event` object. URL-encode filter values; HTTP paths preserve percent escapes and omit the query string. Event search returns a single response without a cursor and shares query admission and work limits. All ingested lines remain available to raw search, including lines that do not map to an event. Use `-ocsf-mappings` to project local formats into these same classes; rules also apply to retained history after restart. See the [OCSF event guide](ocsf-events.md) and [local mapping guide](ocsf-mappings.md) for formats and examples. If the first matching row cannot fit the response limit, search returns 422; exhausted query work returns 503.

Scrape with `curl http://127.0.0.1:8080/metrics` for current gauges and search duration histograms. See the [monitoring guide](monitoring.md) for metric names, labels, and missing measurements.


For inferred recurring log shapes and typed field filters, use `GET /patterns` and `GET /patterns/rows`. See [pattern search](pattern-search.md) for requests, result coverage, and limits.

## Choose a search

| Need | Route | Completeness |
| --- | --- | --- |
| Find an exact literal in original lines | `/query` | Use `page=1` and follow cursors to exhaustion for a complete snapshot walk. |
| Trace a service and request ID on the same line | `/query/requests` | One bounded prefix; narrow the time range or use raw pagination for a complete walk. |
| Filter supported projected events | `/events` | One bounded response; unsupported lines remain in raw search. |
| Explore recurring shapes | `/patterns` and `/patterns/rows` | See [pattern search](pattern-search.md) for coverage and limits. |

Each search includes retained history and committed writes in its captured view. A fresh search can include later writes or backfills; an admission or work-budget failure does not establish absence.

## Live and operational routes

These examples use the standalone listener. See [shared mode](shared-mode.md) for project-prefixed routes and authentication.

| Route | Behavior |
| --- | --- |
| `GET /tail` | Server-sent events for rows committed after subscription, in publication order. Subscription failure returns 503. |
| `GET /healthz` | Empty 200 response for liveness; other methods return 405. |
| `GET /ready` | Write readiness, including active filesystem headroom and the latest terminal commit outcome. |
| `GET /statusz` | Database and follower diagnostics. |
| `GET /checkpointz` | Checkpoint and WAL status; checkpoint counts do not include all query-visible WAL rows. |
| `GET /metrics` | Process-local OpenMetrics gauges and search duration histograms. |
| `GET /` | Embedded browser interface for search, live views, and investigation. |

After subscribing, standalone `/tail` flushes `event: ready` followed by a blank
line. The marker has no `data` field, so browsers use the EventSource `open`
event to detect readiness. Each subsequent `data:` field contains one JSON
object with the committed row's `ts` and exact `line`. Project-prefixed tails
continue to send a named `ready` event with `data: {}`.

```sh
curl -N http://127.0.0.1:8080/tail
# In another terminal:
curl -i http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/statusz
curl http://127.0.0.1:8080/checkpointz
```

Stop the live stream with Ctrl-C. See [monitoring](monitoring.md) for status interpretation, metrics, and shared-mode access; see [source following](source-following.md) for follower diagnostics.
