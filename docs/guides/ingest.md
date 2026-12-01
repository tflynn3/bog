# Ingest and retries

Bog accepts a complete UTF-8 NDJSON batch at `POST /ingest` in standalone mode, or `POST /projects/<project>/ingest` with a send grant in shared mode. Each nonblank object contains exactly one string `ts` and one string `line`. See the [HTTP API guide](http-api.md) for validation and size limits and [shared mode](shared-mode.md) for authentication.

## Concurrent writes

Starting with v6.3.0, concurrent prepared batches can share a durable commit. Bog validates each request before writing and publishes the committed rows before returning an empty 204 to each successful request. Acknowledgment still covers the whole request batch, and a successful response remains durable across restart. Grouping is automatic; no client flag or batching protocol is required. Throughput and latency depend on concurrency, workload, and storage.

## Handling outcomes

| Observation | Client action |
| --- | --- |
| 204 | The whole batch committed. |
| 400 or 413 | Correct the invalid or oversized request before sending it again. |
| 503 after a confirmed capacity or disk-full refusal | The batch was not published by that attempt. Resolve the capacity problem and retry as appropriate. See [storage operations](storage-operations.md). |
| Connection loss or another ambiguous outcome | The batch might have committed. Reconcile before retrying if duplicates matter; a retry can append the same rows again. |

A confirmed failure of one attempt does not resolve an earlier ambiguous attempt. Production ingest does not offer a durable idempotency-key guarantee; the separate [keyed retry contract](../ingest-retries.md) describes staged work, not current server behavior. Intentional duplicate rows remain distinct in searches.
