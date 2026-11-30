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
