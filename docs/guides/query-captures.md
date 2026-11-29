# Query captures and retirement

Paginated raw search holds a snapshot on the server. Use it for a complete,
ordered walk, including when concurrent writes add older timestamps. The
snapshot excludes rows appended after it was opened. A normal query without
`page=1` returns only one page and can be shortened by the response byte limit.

## Open and continue a walk

These examples use the loopback server from the [quickstart](../../README.md#quickstart).
The `-i` option shows response headers as well as NDJSON rows:

```sh
curl -i --get 'http://127.0.0.1:8080/query' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'contains=hello' --data-urlencode 'limit=1' \
  --data-urlencode 'page=1'
```

If the response has a `Bog-Next-Cursor` header, copy its value into `CURSOR`
and request the next page. The token is opaque; preserve it exactly. Keep the
same bounds and filter, and omit `page`. You may change the row limit.

```sh
CURSOR='paste-the-header-value-here'
curl -i --get 'http://127.0.0.1:8080/query' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'contains=hello' --data-urlencode 'limit=1' \
  --data-urlencode "cursor=$CURSOR"
```

Continue until the header is absent. Save each request's input cursor until
its complete response has arrived: if delivery is interrupted, discard the
partial body and retry that cursor. A terminal page's input cursor remains
replayable. An opening response without a cursor needs no retirement.

## Release the snapshot

When done or abandoning the walk, send any cursor issued for it to the same
server, including the input cursor of a terminal page:

```sh
curl -i -X DELETE --get 'http://127.0.0.1:8080/query' \
  --data-urlencode "cursor=$CURSOR"
```

| Response | Meaning |
| --- | --- |
| 204, empty body | Retired, or already retired; repeating the request is safe. |
| 400, `invalid cursor` | Missing, malformed, or issued by another process. Search bounds do not replace the cursor. |
| 500, `query failed` | Releasing an idle source failed. |

Retirement prevents new continuations, which return 410 `query capture expired`.
Already admitted requests can finish; capacity is reusable after their delivery
and source release. Captures also expire after 15 minutes, or sooner if the
source deadline requires it. Cursors are process-local: route all requests to
the issuer, and start a fresh walk after restart or expiry. A restarted issuer
rejects an old cursor with 400.

See [query admission](../query-admission.md) for resource limits and errors,
[response limits](../query-response-limits.md) for oversized records, and the
[exporter](../../cmd/bog-export/README.md) for an automated complete walk.
