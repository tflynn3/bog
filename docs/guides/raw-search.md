# Search raw logs for incident markers

Raw search matches a case-sensitive literal substring of `line` over a
half-open timestamp range. For example, against the server in the
[quickstart](../../README.md#quickstart):

```sh
curl --get 'http://127.0.0.1:8080/query' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'contains=E7' \
  --data-urlencode 'limit=10'
```

The example searches for the two-byte marker `E7`. It returns no rows for
the quickstart data unless a matching line has also been ingested. The response
is ordered NDJSON. An empty successful response means no rows
matched the selected snapshot and range. A nonempty ordinary response is
limited to one page; use [pagination](query-captures.md) to collect all
matches and release the capture when done. Narrow the time range to the
incident window, and URL-encode the literal as shown above.

## Search across checkpoints and recent writes

Bog validates checkpointed segments and builds in-memory filters for ranges
in larger segments. For a literal of at least two **bytes**, those filters
can skip ranges that cannot contain it. Possible matches are still checked
against the original line; a filter is not itself proof of a match. Literals
shorter than two bytes and ranges without a usable filter use exact scanning.

Bog also maintains optional in-memory summaries for committed WAL frames.
These can skip frames that cannot contain the literal, including frames with
newly acknowledged rows that have not been checkpointed. A possible match
is checked against the original line. If a frame has no usable summary, Bog
scans it exactly. Summary memory is bounded; reaching that bound does not
make rows invisible. Results preserve timestamp and append order across both
sources, including after restart.

A two-byte UTF-8 character also meets the byte threshold; a one-byte literal
uses exact scanning. Selective markers can reduce work for rare or absent
terms, but performance depends on the data, range, checkpoint layout, available
summaries, and suffix. The optimization does not guarantee a latency or work
budget. Inspect
`GET /checkpointz` for the selected checkpoint's row count and size totals;
it is not a count of all query-visible rows.

## When a search fails

| Response | Action |
| --- | --- |
| 503 `query work budget exhausted` | Narrow the time range or choose a more selective literal; an operator can also adjust `-query-work-budget`. |
| 503 `query capacity exhausted` | Retry after concurrent work drains; retire unneeded paginated captures. |
| 422 `query record exceeds response byte limit ...` | The first matching record cannot fit; an operator can raise `-query-max-response-bytes`. |

An error is not an empty result. See [query admission](../query-admission.md)
and [response limits](../query-response-limits.md) for the full contracts.
