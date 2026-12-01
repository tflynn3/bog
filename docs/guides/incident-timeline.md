# Investigate an incident timeline

The browser timeline brings matching committed lines from Bog's local sources into one view. Open the root page and select **Incident timeline**, or open `/timeline`. Enter a start time in RFC3339, an optional end time, a key and an exact value, then search. The interval includes the start and excludes the end; a blank end covers the supported timestamp domain. Times in results are ordered by timestamp and append order.

For example, after ingesting a line containing `user=ana host=edge-01 request_id=r-7`, open this URL on the Bog host:

```sh
curl --get 'http://127.0.0.1:8080/timeline' \
  --data-urlencode 'start=2026-01-02T00:00:00Z' \
  --data-urlencode 'end=2026-01-03T00:00:00Z' \
  --data-urlencode 'key=user' \
  --data-urlencode 'value=ana'
```

The response is HTML; use the browser to expand a match, inspect its raw line and immediate unfiltered neighbors within the time bounds, and view mapped OCSF fields where available. Pivot links use identifiers found on the match and preserve the time bounds. The timeline shows the newest 100 matches and reports when older matches were omitted. Narrow the interval or pivot to investigate those earlier records. An empty result means no matching lines in that snapshot.

| Key | Recognized identifiers |
| --- | --- |
| `user` | `user=VALUE` in application lines, or the user in a supported OpenSSH sign-in |
| `host` | `host=VALUE` in application lines, or the host in a supported OpenSSH sign-in |
| `request` | `request_id=VALUE` in application lines, or a `request_id` query parameter in a supported Common Log Format request |

Application identifiers must be complete whitespace-delimited fields with nonempty values. Matching is exact and case-sensitive. HTTP query parameters are decoded once; use URL encoding for timeline values and pivots. Unsupported formats may still be found with [raw search](raw-search.md), and supported event projections are described in the [OCSF guide](ocsf-events.md).

Use **Watch** on a searched timeline to refresh it as committed data arrives; **Stop Watch** stops refreshes. Leaving the end blank allows new timestamps within the open interval to appear. Watch and timeline searches share bounded query resources, so a capacity or work-limit failure is not evidence of no matches. For source setup, see [source following](source-following.md); for admission limits, see [query admission](../query-admission.md).

## Hand off an offline report

1. Search the timeline and inspect the matches and their context. Check **Include in report** on each entry to hand off.
2. Select **Download incident report**. Open the downloaded `incident-report.html` in a browser; it can be viewed without a connection to Bog.
3. Review the file before sharing it: selected entries include their timestamps, raw lines, available OCSF fields, and neighboring raw context within the search bounds. They appear in timestamp and append order. The file contains log data.

The report is generated from a fresh snapshot of the same search, not a saved copy of the page. Select at least one of the displayed matches; the timeline shows at most the newest 100. If a selected entry is no longer in that result window, the server returns HTTP 409 instead of a partial report. Search again and make a fresh selection. Query capacity, work, and response limits also apply to report generation.

The browser submits a URL-encoded form to `POST /timeline/report` with the search parameters and selected row tokens. A successful response is an HTML attachment named `incident-report.html`. An empty or invalid selection returns 400; an oversized form returns 413, and an unsupported form content type returns 415.

## Shared project timeline

In shared mode, sign in to the root page and select **Incident timeline** to search across every project for which your account has search permission. The combined view is also available at `GET /projects/timeline`. An account with no searchable project receives 403; invalid credentials receive 401. Each project is captured separately as the search runs, so the combined view is not a single simultaneous snapshot across projects. Results show project identity and are ordered by timestamp, project ID, and append order. Context comes from the same project as the match. The newest 100 matches across the combined view are shown.

Watch refreshes the combined search. A failed project scan or resource refusal fails the whole search rather than returning a partial timeline. To download a combined report, select entries from projects for which you have both search and export permission. `POST /projects/timeline/report` checks those grants for every selected project and returns 403 if any is unauthorized. It resolves the selection against a fresh combined window; if an entry has fallen out of that window, it returns 409. The report contains selected entries and their project identities, raw context, and available mapped fields. See [shared mode](shared-mode.md) for configuration and permissions.


## Compare event counts

In shared mode, open **Incident timeline** and select **Event counts**, or visit `/projects/timeline/counts`. Choose an OCSF event class, RFC3339 start and end, a positive whole-second bucket width, and a group: project or a field supported by that class. Optional exact filters use the same rules as [event search](ocsf-events.md). For example, after signing in as an account with search access:

```sh
curl -u analyst --get 'http://127.0.0.1:8080/projects/timeline/counts' \
  --data-urlencode 'start=2026-01-02T00:00:00Z' \
  --data-urlencode 'end=2026-01-02T00:03:00Z' \
  --data-urlencode 'step=60' \
  --data-urlencode 'class_uid=4002' \
  --data-urlencode 'group=project'
```

The HTML table counts matching committed rows in half-open buckets anchored at the start, with at most 120 buckets; the last ends at the requested end. Duplicate appends count separately. Project grouping includes every searchable project, even with zero counts. Field grouping includes observed values after filtering; absent fields have no series. HTTP Activity can also be grouped by `http_request.http_method`.

Select a nonzero count to view original lines for that bucket and series. The drill-down checks current search grants and scans a fresh capture, so its results can differ from the earlier count as data or permissions change. It shows the newest matching lines and indicates truncation. Each project's count comes from its own capture, not a simultaneous installation-wide snapshot. Accounts without a searchable project receive 403; invalid credentials receive 401. Invalid parameters return 400, and resource or work exhaustion can return 503 without a partial table. Project and global search admission limits apply to counts and drill-downs.

## Compare pattern changes

In shared mode, select **Pattern changes** from the incident timeline, or open `/projects/timeline/changes`. Enter RFC3339 start, split, and end timestamps. The baseline `[start, split)` and incident `[split, end)` must be adjacent, strictly increasing, and equal in duration. For example, sign in as an account with search access and request the HTML comparison:

```sh
curl -u analyst --get 'http://127.0.0.1:8080/projects/timeline/changes' \
  --data-urlencode 'start=2026-01-02T00:00:00Z' \
  --data-urlencode 'split=2026-01-02T00:01:00Z' \
  --data-urlencode 'end=2026-01-02T00:02:00Z'
```

Bog combines counts across all projects the account can search. Identical appends count separately. A **New** pattern has no baseline matches and at least five incident matches. A **Rising** pattern has a positive baseline, at least three times as many incident matches, and at least five additional matches. Results show total and per-project counts and first incident sightings. Expand **Original lines and OCSF** to inspect examples and available projections.

The comparison classifies committed raw lines independently of the asynchronous pattern learner; an unclassifiable line has its own literal identity. A displayed label may be shorter than the underlying shape. Each project contributes a snapshot taken separately during the request, so the result is not a simultaneous installation-wide snapshot. An empty result means no patterns met these thresholds in those snapshots, not that no logs changed.

Invalid or unequal windows return 400; invalid credentials return 401 and an account without a searchable project receives 403. Project admission limits can return 429, and exhausted shared resources or work can return 503. A failed scan fails the comparison rather than returning a partial result. See [shared mode](shared-mode.md#per-project-concurrency-limits) and [query admission](../query-admission.md) for limits.
