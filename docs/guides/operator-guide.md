# Operator guide

Bog runs on Linux with a service-owned local data directory. Start with the
[quickstart](../../README.md#quickstart), including its storage preflight, then
choose the deployment and maintenance procedures for your installation.

## Deploy and ingest

| Task | Guidance |
| --- | --- |
| Run one database | [Storage operations](storage-operations.md) covers filesystem prerequisites, preflight, startup errors, and disk-full recovery. Standalone HTTP needs a trusted network or an authenticated access layer. |
| Share an installation | [Shared mode](shared-mode.md) covers the private configuration, loopback listener, Basic authentication, project grants, and admission limits. |
| Send logs | [Ingest and retries](ingest.md) explains whole-batch acknowledgments, concurrent group commits for sustained writers, and unknown outcomes after a lost response. |
| Follow existing sources | [Source following](source-following.md) covers file and journal formats, rotation, checkpoints, and project assignments. |
| Add disk capacity | [Local volumes](local-volumes.md) explains registering a second directory and the requirement to keep both members available. |

## Observe and investigate

In standalone mode, use `/healthz` for liveness, `/ready` for write readiness, `/statusz` and
`/checkpointz` for status, and `/metrics` for OpenMetrics measurements. See
[monitoring](monitoring.md) for interpretation and shared-mode access. A
checkpoint's row count does not include every query-visible WAL row.

For a search, choose [raw literals](raw-search.md), [exact service and request
ID](request-search.md), [inferred patterns](pattern-search.md), or [OCSF
events](ocsf-events.md). The [incident timeline](incident-timeline.md) brings
matching entries and their context together. A successful empty search is a
miss only within its requested snapshot and time range; a capacity or work
budget error is not a miss. Use [query captures](query-captures.md) for a
complete paginated raw walk and release captures when finished.

## Protect and recover data

| Task | Guidance |
| --- | --- |
| Back up and restore | [Backup and restore](backup-restore.md) covers live capture, verification, and restore. Standalone live backup refuses a multi-volume database; shared backups cover both members. |
| Understand storage and indexes | [Packed checkpoints](packed-checkpoints.md) describes compression, counters, and recovery; raw lines remain authoritative. |
| Rehearse a shared upgrade | [Upgrade to v6](upgrade-v6.md) describes the same-host procedure from v5.4.0. |
| Upgrade an older installation | [Upgrade to v2](upgrade-v2.md) covers the paused-intake procedure from v1.23.0. |
| Export or verify | See the [exporter](../../cmd/bog-export/README.md) and [verifier](../../cmd/bog-verify/README.md) command guides. |

## Plan for retained history

Packed checkpoints and archive rollover let searches span retained history
and newly committed writes while intake continues. Actual disk use and query
work depend on the data and filters; provision for the WAL, indexes and
maintenance as well as checkpoint segments. Check the
[packed checkpoint guide](packed-checkpoints.md) and
[storage operations](storage-operations.md) before sizing a deployment.

The v8.0.0 release-scale rollover tests exercise raw and OCSF searches during
publication and after restart. The release commit records that a 50 GB run
remained unqualified, so do not treat that scale as a verified capacity
guarantee. Monitor your own workload and treat admission or work-budget
failures as incomplete searches, not evidence of absent records.

## Release stewardship

When upgrading or sizing through v8.3.0, check the actual workload rather than
assuming a fixed compression ratio or search latency. Packed checkpoints keep
original lines available for raw search and recovery, while event sidecars are
derived and may need rebuilding. Search and ingestion continue across retained
history and committed writes subject to admission and work budgets. For rare
text or a short incident window, start with a selective literal and a narrow
time range; v8.2.0 improves retained raw-page seeking and candidate pruning.
Exact matching still checks original lines, and performance depends on the
workload. Follow the
[packed checkpoint guide](packed-checkpoints.md) for counters and the
[storage guide](storage-operations.md) for disk headroom and recovery.

The v8.3.0 backfill work defers the initial checkpoint during sustained bulk
intake, subject to WAL pressure and a settled or quiet durable head. Monitor
receipts, live tail, query results, and checkpoint coverage separately: a 204
confirms a durable batch, while checkpoint coverage can follow later. The
[release benchmark guide](benchmark-release.md) records the limits of the
available parity evidence.
