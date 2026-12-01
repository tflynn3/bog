# Monitor Bog

In standalone mode Bog serves OpenMetrics on the normal HTTP listener. Scrape it from a trusted
network or through an authenticated access layer; the standalone listener has no built-in
authentication.

```sh
curl -i http://127.0.0.1:8080/metrics
```

`GET /metrics` returns OpenMetrics text with `Cache-Control: no-store` and a
final `# EOF`. Other methods return 405 with `Allow: GET`. Measurements are
local to the running process; search histogram counters reset on restart.

| Gauge | Meaning |
| --- | --- |
| `bog_write_ready` | 1 when the write readiness probe reports ready, otherwise 0. |
| `bog_write_disk_full` | 1 when the probe reports disk full, otherwise 0. |
| `bog_filesystem_available_bytes` | Available bytes on the active data filesystem. |
| `bog_process_resident_memory_bytes` | Current process resident memory in bytes. |
| `bog_memory_budget_bytes` | Configured service memory budget in bytes. |

The filesystem and resident-memory gauges are omitted when their measurements
are unavailable, so a missing series should not be interpreted as zero. Use
`GET /ready` and `GET /statusz` for readiness and diagnostic details, and
`GET /checkpointz` for checkpoint and WAL status. See [storage operations](storage-operations.md)
for disk-full recovery and startup diagnostics.

`bog_search_duration_seconds` is a cumulative histogram of completed search
requests. Its `route` label is `query` or `events`; `result` is `match`,
`empty`, `work_budget`, or `other`. The `other` category includes errors and
failed delivery. Buckets have upper bounds 0.01, 0.1, 1, 5, and `+Inf`
seconds, with `_count` and `_sum` series. The labels do not contain query text
or user input. Compare rates and duration distributions over time, and use
[query admission](../query-admission.md) and [raw search guidance](raw-search.md)
to investigate work-budget refusals. A work-budget refusal does not establish
that a search has no matches.

## Shared installation status

Shared mode exposes installation-wide status to accounts configured with `"monitor": true`. Sign in at `/` to see the status panel, or request the JSON snapshot:

```sh
curl -i -u operator http://127.0.0.1:8080/statusz
```

Curl prompts for the password. Configure the account as shown in the [shared-mode guide](shared-mode.md). Monitoring does not grant access to project data, and project grants do not grant monitoring. Missing or invalid credentials return 401; an authenticated account without monitoring returns 403. For a monitor, methods other than GET return 405 with `Allow: GET`; an unavailable snapshot returns 503. Successful responses use `Cache-Control: no-store`.

| JSON field | Meaning |
| --- | --- |
| `write_status` | Aggregate write readiness, including disk-full state. |
| `raw_search_status` | Aggregate raw search readiness. |
| `event_search_status` | OCSF search readiness across projects, including partial recovery. |
| `filesystem_available_bytes` | Available space on the shared data filesystem, or `null` when unavailable. |
| `resident_memory_bytes` | Process resident memory, or `null` when unavailable. |
| `resident_memory_budget_bytes` | Configured process memory budget. |
| `project_limits` | Per-project write and search limits, in-flight operations, limit state, and refusal counts. |
| `backup_schedule` | Latest verified scheduled backup and latest scheduled failure, when scheduling is enabled; otherwise `null`. |

The readiness and resource measurements are installation-wide. `project_limits` is keyed by project ID; each `writes` and `searches` object has `limit`, `in_flight`, `at_limit`, and `refused`. A null limit means uncapped, and refusal counts reset on restart. See [per-project concurrency limits](shared-mode.md#per-project-concurrency-limits) for configuration and 429 responses. Shared mode does not expose standalone `/metrics`, `/ready`, or `/checkpointz`.

Scheduled backup outcomes are recorded independently: a later success does not clear the latest failure. See [scheduled backups](backup-restore.md#schedule-verified-shared-backups) for setup and operational guidance.
