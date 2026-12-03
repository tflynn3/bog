# Search raw logs for incident markers

Raw search matches a case-sensitive literal substring of `line` over a
half-open timestamp range. For example, against the server in the
[quickstart](../../README.md#quickstart):

```sh
curl --get 'http://127.0.0.1:8080/query' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'contains=!' \
  --data-urlencode 'limit=10'
```

The example searches for the one-byte marker `!`. It returns no rows for
the quickstart data unless a matching line has also been ingested. The response
is ordered NDJSON. An empty successful response means no rows
matched the selected snapshot and range. A nonempty ordinary response is
limited to one page; use [pagination](query-captures.md) to collect all
matches and release the capture when done. Narrow the time range to the
incident window, and URL-encode the literal as shown above.

## Search for a five-byte incident code

For a rare code such as `E1234`, use the same endpoint and exact literal:

```sh
curl --get 'http://127.0.0.1:8080/query' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'contains=E1234' \
  --data-urlencode 'limit=10'
```

A five-byte probe tests the complete code, so it can skip a range or frame
where similar fragments occur but the code itself does not. Hash collisions
can still produce possible matches; Bog checks those against the original
lines. A successful empty response confirms no match in the selected snapshot
and range, while a work-budget error does not.

## Search for a longer incident code

```sh
curl --get 'http://127.0.0.1:8080/query' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'contains=E1234567' \
  --data-urlencode 'limit=10'
```

For longer literals, retained search also probes wider windows when the
summary has the corresponding bitmap. Eight-byte windows can prune checkpoint
ranges and committed WAL frames even when the code's seven-byte fragments are
common; nine-byte windows can distinguish longer literals whose eight-byte
fragments are common. A successful empty response confirms a miss only for the
selected snapshot and range; a budget refusal is not a miss. The retained-search
tests exercise selective hits and misses across checkpointed
history and the committed WAL, including after restart and under a fixed work
budget. Selectivity depends on the actual data; even eight-byte fragments can
be common, so pruning does not guarantee that a longer literal fits a budget.

## Narrow an incident window

Use the smallest useful `[start,end)` interval when investigating a known
time. Retained searches can seek into raw pages and prune literal candidates,
including for short windows, while committed WAL rows remain searchable. These
optimizations do not change matching or ordering: exact checks use the original
line, and equal timestamps retain append order. A fresh query can see writes
or backfills acknowledged after an earlier query.

## Search across checkpoints and recent writes

Bog validates checkpointed segments and builds in-memory filters for ranges
in larger segments. For a nonempty literal, including a one-byte marker,
those filters can skip ranges that cannot contain it. Possible matches are still checked against the
original line; a filter is not itself proof of a match. An empty literal and
ranges without a usable filter use exact scanning.

Bog also maintains optional in-memory summaries for committed WAL frames.
These can skip frames that cannot contain the literal, including frames with
newly acknowledged rows that have not been checkpointed. A possible match
is checked against the original line. If a frame has no usable summary, Bog
scans it exactly. Summary memory is bounded; reaching that bound does not
make rows invisible. Results preserve timestamp and append order across both
sources, including after restart.

Filters operate on bytes, including the bytes of UTF-8 characters. One-byte literals use byte membership; two- through six-byte literals probe the complete byte sequence. For longer literals, retained search samples up to 32 windows of each applicable width: six, seven, eight, and nine bytes, including the first and last. If a wider bitmap is unavailable, the remaining summary and exact scan still preserve correctness. Selective
markers can reduce work for rare or absent terms, but performance depends on
the data, range, checkpoint layout, available summaries, and suffix. The optimization does not guarantee a latency or work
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
