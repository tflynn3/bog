# Trace a request by service and ID

In standalone mode, `GET /query/requests` finds rows containing both an exact
`service` and an exact `request_id` in the same line. Both values are
case-sensitive. It searches a captured view of checkpointed history and the
committed WAL, including newly acknowledged writes, and returns the original
rows as NDJSON in timestamp order, with append order breaking ties.

For example, start the server as in the [quickstart](../../README.md#quickstart),
then ingest and search a request:

```sh
printf '%s\n' '{"ts":"2025-01-01T00:00:00Z","line":"service=api request_id=r-7 stage=start"}' | \
  curl -i -X POST http://127.0.0.1:8080/ingest --data-binary @-
curl --get 'http://127.0.0.1:8080/query/requests' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'service=api' \
  --data-urlencode 'request_id=r-7' \
  --data-urlencode 'limit=10'
```

`start` and `end` are required RFC3339 timestamps and define `[start,end)`.
Both filters are required and nonempty. `limit` defaults to 500 and must be
between 1 and 1000. Invalid parameters return 400. The response is a single
ordered prefix, bounded by the limit and the configured response byte cap;
it has no continuation cursor. Narrow the window or use a paginated
[raw query](query-captures.md) when you need a complete walk. A successful
empty response means no matching row in that captured view and window.

## Supported fields

For application lines, Bog recognizes whitespace-separated `service=value`
and `request_id=value` fields. Values are literal, so `request_id=r%2D7`
does not match `r-7`. For Common Log Format access lines, Bog reads these
fields from the request URL's query parameters and decodes names and values
once using URL query encoding. Malformed query encoding invalidates those
fields. Duplicate fields can match independently; both requested values must
occur on the same row. Substrings and nested field names do not match.

Candidate summaries can skip irrelevant retained ranges and WAL frames, but
Bog verifies matches against the raw line and scans uncovered data exactly.
A fresh request captures a fresh view, so later writes or backfills may change
its results. Search is subject to query admission and work limits: a 503 is
not an empty result. If the first matching row exceeds the response limit,
the server returns 422. See [query admission](../query-admission.md) and
[response limits](../query-response-limits.md).
