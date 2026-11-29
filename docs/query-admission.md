# Query admission and work limits

The server applies these limits to `GET /query` and `GET /events`, including
first pages and continuations. All three flags require positive values.

| Flag | Default | Unit |
| --- | ---: | --- |
| `-query-concurrency` | 8 | In-flight query handlers per server |
| `-query-work-budget` | 1073741824 | Work units per request |
| `-query-max-response-bytes` | 33554432 | Encoded NDJSON bytes per response |

A query acquires a slot immediately or returns 503. It holds that slot through
body delivery, including time spent waiting on a slow reader. Ingest and health
requests use independent paths. The default server allows up to 64 capture
slots shared by paginated raw walks and event searches, including openings
preparing a plan and retired or expired captures whose users or source
releases are still draining. Event searches hold a slot only for the request.

An ordinary raw query (without `page` or `cursor`) does not reserve one of
these slots. It can therefore run when paginated captures have filled the
allowance, but it still needs query admission and scan and response resources,
and must fit within the work budget. Its temporary view remains pinned through
response delivery and is then released. It returns one page without a cursor;
use a paginated walk when a complete result is needed.

## Work accounting

Each admitted request has one work meter tied to its context. The page source
charges capture, index traversal, positioning, seek, merge, visibility, filter,
and lookahead work. The in-memory source charges one unit per candidate, plus
one per decoded line byte for candidates eligible for matching. Revisiting a
candidate costs work again.

HTTP charges one unit per decoded line byte for response encoding, then
reserves one unit per 16 encoded NDJSON bytes for delivery, rounded up.
Delivery includes JSON escapes and each record's terminating newline.

The legacy in-memory server captures ordered match offsets in one scan. It
measures records and certifies the work needed to replay any fitting page up
to exhaustion or the first oversized match. A resume uses those offsets to
read captured matches directly. HTTP charges a fixed unit for cursor
authentication or signing and one unit per literal byte for hashing the filter.

With the retained-history page source, HTTP charges for cursor signing and
authentication in fixed-size blocks and one unit per literal byte when
hashing the filter. Before returning the first cursor, HTTP uses the opening
request's meter to certify through exhaustion or the first oversized match.
It stores up to 512 scan anchors and row counts and records the exact encoded
size of the oversized match when present. The plan retains no row bodies.
A continuation reuses the certified source limits and exclusive anchors and
can start within a scan or span scans. Its source calls, encoding, delivery,
and cursor work fit within the issuing budget for any valid client row limit,
including a smaller one. A fixed-budget walk may still encounter temporary
admission saturation or expire.

Opening a paginated query certifies the walk within its work budget. A large
result set may require a higher budget even when each requested page is small.

## HTTP responses

| Status | Plain-text body | Meaning |
| --- | --- | --- |
| 400 | `invalid cursor` | The token is malformed, came from a different issuer, is missing on retirement, or the continuation filter changed. |
| 408 | `request cancelled` | The handler observed cancellation before committing the response. |
| 410 | `query capture expired` | The authenticated capture expired, was retired, or became unavailable. Start a fresh walk. |
| 422 | `query record exceeds response byte limit (cap … bytes, requires … bytes)` | The first match of this page cannot fit on its own. Before expiry or retirement, retrying the cursor returns the same error. |
| 503 | `query capacity exhausted` | Query concurrency or aggregate scan or response resources are exhausted, a request needing a capture slot finds them full, or the handler is closing. |
| 503 | `query work budget exhausted` | The request could not finish within its work or replay plan bounds. |

These responses carry neither NDJSON rows nor a `Bog-Next-Cursor` header.
A continuation can retry a temporary failure using its original cursor while
the capture is live. See [query response limits](query-response-limits.md) for
pagination details.

## Capture lifecycle

Send `DELETE /query?cursor=TOKEN` to release a paginated capture on the
issuing process. Use any continuation issued for the capture, including
the input cursor of a terminal page. Retirement uses only the cursor and
works while GET admission is saturated. Success returns an empty 204,
including on repeats after expiry or release. A missing, malformed, or
foreign cursor returns 400 with `invalid cursor\n`, even with search bounds
present. An idle source release that fails returns 500 with `query failed\n`.

Reading a terminal page keeps its input cursor replayable and its slot
occupied until retirement or expiry.

Retirement immediately bars new resumes. A continuation with the original
bounds and filter returns 410 with `query capture expired\n` and no next
cursor. Admitted requests hold the capture through delivery. A slot becomes
reusable after the last user drains and the source release returns.

The handlers returned by `NewWithQueryLimits` and `NewWithPageSource` both
expose `RetireQueryCapture(token)` and `Close(ctx)`.

An opening releases its capture when no cursor is needed, preparation fails,
or the writer confirms that headers were never sent. A transport failure
with uncertain header delivery keeps the capture replayable. During shutdown
the command drains the HTTP server and calls `Close(ctx)` before closing its
storage owner. `Close` retires all captures, waits for their release within
the supplied context, and reports release errors from the drain. The caller
can call `Close` again to await cleanup after a deadline.
