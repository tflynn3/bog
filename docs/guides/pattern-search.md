# Search inferred log patterns

Bog learns recurring shapes from committed raw lines and infers varying integer, IPv4, and string fields. This offers a way to explore unfamiliar logs without configuring OCSF mappings. In standalone mode open `/patterns` from the home page; in shared mode open the Patterns page for a project with search permission. Select a pattern and field, choose Equals or Integer at least, enter a value and time window, and search. Results show the inferred values and the exact original line.

## Query rows

`GET /patterns/rows` returns NDJSON. Supply RFC3339 `start` and `end` bounds; the interval includes `start` and excludes `end`. The optional `limit` defaults to 500 and accepts 1–1000. Results are ordered by timestamp and append order. This request returns rows from all learned patterns in the window:

```sh
curl 'http://127.0.0.1:8080/patterns/rows?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&limit=10'
```

Each row contains `ts`, `line`, `pattern`, and `fields`; each field contains an `id`, `type`, and `value`. To filter, obtain the pattern and field IDs from results or the page, then supply `pattern`, `field`, `op`, and `value` together. Use `op=eq` for all three field types or `op=gte` for signed integer fields. Values must be valid for the inferred type; URL-encode them. A `pattern` alone restricts results to that pattern. Invalid parameters or field values return 400. Shared requests use `/projects/<project>/patterns/rows` and Basic authentication with the project's search grant.

## Coverage and limits

The learner processes committed history asynchronously, including after restart. The page may initially show no recurring patterns, and a search covers only the committed prefix included in its current model. Standalone `/metrics` exposes `bog_patterns_lag_rows`, the lag measured at the most recent learner poll. A zero lag is not a promise about writes committed since that poll.

Patterns and types are inferred, bounded, and can change as the model learns; one-off or unsupported lines may not appear. Pattern search is therefore not an exhaustive raw search. Use [`/query`](http-api.md) for literal searches over raw history or [`/events`](ocsf-events.md) for supported OCSF projections. Pattern results have no continuation cursor and may be limited by the requested row limit or response size. They share query admission, scan, response, capture and work budgets; capacity or work exhaustion can return 503, and an oversized first row can return 422. An error or an empty pattern result does not establish that no raw line exists.
