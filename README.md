# Bog

## Overview

Bog is a durable raw-log service for Linux. One process owns a local database and serves ingest, search, and a browser UI over HTTP. Standalone mode can span two registered local data directories and relies on a trusted network or authenticated access layer. Shared mode uses a private account file, HTTP Basic authentication, and per-project send, search, and export grants on a loopback listener.

## Highlights

- Share a private installation across projects with independent send, search, and export permissions, and optional per-project write and search concurrency limits.
- Durably acknowledge complete NDJSON batches and recover acknowledged logs after restart. Concurrent ingest requests can share a durable commit, while each success still acknowledges its whole batch. Packed checkpoints compress repeated message templates and typed values while preserving exact raw lines; derived OCSF projections support indexed event search.
- Import and follow timestamped application log files, including rename-and-replace rotation, and Linux journal entries; assign local sources to projects in shared mode.
- Search raw lines by time and literal substring; walk a pinned snapshot with continuation cursors. Explore recurring patterns and search inferred fields without writing parsing rules.
- Trace an exact service and request ID across retained history and newly acknowledged logs; find selective error phrases with raw search. Search summaries can skip irrelevant checkpoint ranges and WAL frames; exact matching still checks the original lines. Performance depends on the data and available summaries.
- Keep ordinary raw searches available when paginated captures fill their allowance, subject to the other query limits.
- Search indexed OCSF Process Activity, Account Change, Authentication, and HTTP Activity events derived from supported log lines, including Linux audit and OpenSSH public-key sign-ins. Define local mappings for your own formats; preview and apply per-project mappings while a shared installation is running.
- Reconstruct an incident across local sources or authorized shared projects in a browser timeline, inspect neighboring raw lines and mapped fields, and download selected entries as an offline HTML report. Compare OCSF event counts across searchable projects and drill into original lines. Compare adjacent windows to find new and sharply rising log patterns across services.
- Inspect database status, search history, and follow newly committed rows in the browser. Shared-mode monitors can view installation status and project admission counters without project access.
- Scrape OpenMetrics for storage headroom, write readiness, memory, and search duration.
- Expand a searchable history onto a second local directory while retaining access to older rows.
- Create verified backups of a shared installation on a schedule, restore it on another host, and rehearse a same-host upgrade before a brief interruption; standalone live backup supports one directory.

## Quickstart

On Linux, with Go 1.27 installed:

```sh
go build ./cmd/bog
mkdir -m 700 ./data
./bog -data-dir ./data -check-storage
./bog -data-dir ./data -addr 127.0.0.1:8080
```

In another terminal:

```sh
printf '%s\n' '{"ts":"2025-01-01T00:00:00.123456789Z","line":"hello"}' | curl -i -X POST http://127.0.0.1:8080/ingest --data-binary @-
curl 'http://127.0.0.1:8080/query?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&contains=hello&limit=10'
```

The ingest returns 204 after the whole batch is durably committed. The query returns an NDJSON row containing `hello`; its time range includes `start` and excludes `end`. Open <http://127.0.0.1:8080/> for the UI. Stop the server with Ctrl-C; the process drains requests and storage before releasing its directory lock.

## CLI Flags

Build the commands with `go build ./cmd/bog`, `go build ./cmd/bog-export`, and `go build ./cmd/bog-verify`. Each command supports `-h`.

| Binary | Purpose | More information |
| --- | --- | --- |
| `bog` | Serve logs, check storage, create or restore backups, and prepare an upgrade | Flags below, [backup guide](docs/guides/backup-restore.md), and [upgrade guide](docs/guides/upgrade-v6.md) |
| `bog-export` | Export a complete paginated query to NDJSON, optionally with a progress checkpoint | [Exporter guide](cmd/bog-export/README.md) |
| `bog-verify` | Verify a backup, compare it with a server, or run a restore drill | [Verifier guide](cmd/bog-verify/README.md) |

| `bog` flag | Default | Purpose |
| --- | --- | --- |
| `-data-dir` | `.` | Existing data directory |
| `-project-config` | empty | Enable shared mode using a private JSON account and project configuration |
| `-additional-data-dir` | empty | Register a second local directory for new writes; empty on first registration |
| `-backup-dir` | empty | Enable live backup publication into this existing directory |
| `-backup-interval` | unset | Schedule verified shared backups at a positive duration, such as `24h`; requires `-project-config` and `-backup-dir` |
| `-addr` | `127.0.0.1:8080` | HTTP listen address |
| `-check-storage` | `false` | Check Linux storage prerequisites and exit without serving |
| `-follow-file` | none | Follow a timestamped application log file; repeat for multiple files |
| `-follow-journal` | `false` | Import and follow the local Linux journal using `journalctl` |
| `-journal-file` | empty | Follow an explicit journal file; requires `-follow-journal` |
| `-ocsf-mappings` | empty | Load local OCSF projection rules from a JSON file at startup |
| `-upgrade-receipt` | empty | Validate a rehearsed shared upgrade before recovery and listening |
| `-export-stopped` | `false` | Export committed history from a stopped database as NDJSON and exit |
| `-verify-upgrade-from` | empty | Compare recovered history with an NDJSON reference before listening |
| `-storage-check-format` | `text` | Preflight output: `text` or `json` |
| `-startup-error-format` | `text` | Covered startup storage errors: `text` or `json` |
| `-query-max-response-bytes` | `33554432` | Maximum encoded NDJSON bytes per response |
| `-query-concurrency` | `8` | Maximum concurrent admitted queries |
| `-query-work-budget` | `1073741824` | Maximum work units per query |

For two-directory setup and its operational limits, see [local volume expansion](docs/guides/local-volumes.md). The `bog` subcommands `backup`, `verify-backup`, and `restore-backup` manage backup bundles; `prepare-upgrade` rehearses a shared upgrade. See the [backup guide](docs/guides/backup-restore.md) and [upgrade guide](docs/guides/upgrade-v6.md) for their flags and complete procedures.

To import existing lines and follow new ones, see the [source following guide](docs/guides/source-following.md) for input formats, rotation, project assignments, checkpoints, and recovery.

## HTTP & OCSF Query API

The routes below describe standalone mode. Shared mode exposes project operations under `/projects/<project>/` with Basic authentication and independent grants; its route inventory, mapping controls, and restrictions are in the [shared-mode guide](docs/guides/shared-mode.md).

| Method and route | Purpose |
| --- | --- |
| `POST /ingest` | Append a validated NDJSON batch; 204 on durable success |
| `GET /query` | Search raw lines by time and substring, with optional snapshot pagination |
| `GET /query/requests` | Find raw lines with an exact service and request ID in a time window |
| `DELETE /query?cursor=TOKEN` | Release a paginated query capture |
| `GET /events` | Search supported indexed OCSF events |
| `GET /patterns` | Explore inferred patterns and fields in the browser |
| `GET /patterns/rows` | Search learned patterns and return matching rows as NDJSON |
| `GET /tail` | Stream newly committed rows as server-sent events |
| `GET /timeline` | Render an incident timeline as HTML |
| `POST /timeline/report` | Download selected timeline entries as an HTML attachment |
| `GET /healthz` | Return 200 when the server is listening |
| `GET /ready` | Report write readiness and its reason |
| `GET /statusz` | Report database, write, event-search, disk and memory status as JSON |
| `GET /checkpointz` | Report checkpoint rows, storage sizes and WAL retirement as JSON |
| `GET /metrics` | Expose OpenMetrics storage, memory, and search measurements |
| `POST /backups` | Create a named live backup for a single-directory database when `-backup-dir` is configured |
| `GET /` | Browser UI |

Send UTF-8 NDJSON to `/ingest`; a 204 confirms the entire batch was committed. Concurrent requests can share a commit; clients must handle each response independently and a lost response has an unknown outcome. Search with RFC3339 `start` and `end` bounds and an optional case-sensitive `contains` filter. Use `page=1` and continuation cursors for a complete snapshot walk, and retire the capture when finished. An ordinary query can return a single short page. `/events` searches indexed OCSF projections while raw search retains every line. A successful empty result is a miss within the requested range and snapshot; an error is not a miss.

```sh
curl 'http://127.0.0.1:8080/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z&class_uid=3002&user.name=ana&status_id=2&limit=10'
curl http://127.0.0.1:8080/metrics
```

For exact request tracing, see the [request search guide](docs/guides/request-search.md). See the [HTTP and OCSF API guide](docs/guides/http-api.md) for input validation, pagination, errors, event classes, and filters. The [monitoring guide](docs/guides/monitoring.md) describes metrics and shared installation status.

## Browser UI

The root page shows health, write and event-search status, checkpoint compression, memory and disk measurements. Its Patterns page discovers recurring log shapes and lets you filter inferred fields; see [pattern search](docs/guides/pattern-search.md) for coverage and limits. It supports raw history search with next-page navigation, OCSF event filters and details, and a live tail of new committed rows. The Incident timeline searches an exact user, host, or request ID across supported lines, shows surrounding raw context, and offers pivots and Watch. Select entries and download an offline HTML incident report for handoff. See the [incident timeline guide](docs/guides/incident-timeline.md) for matching rules, reports, and limits. During event-index recovery the status indicates that raw search remains available. In standalone mode the UI uses the same unauthenticated listener as the API. In shared mode, authenticated users can search one timeline across all projects for which they have search access. Reports require both search and export permission for every selected project. Shared pattern changes compare equal baseline and incident windows across searchable projects, with original-line examples and available OCSF fields. Shared event counts group events into time buckets by project or projected field, with links to original lines; see [event counts](docs/guides/incident-timeline.md#compare-event-counts). Accounts with the independent monitor capability also see installation status.

## Storage & Recovery

Use a trusted, service-owned local filesystem and parent directory supporting advisory locking, atomic rename, file and directory sync, and powersafe overwrite. Keep the entire data directory together. Bog acquires an exclusive lock and validates durable authority before listening; it selects a retained generation and committed WAL suffix, advances checkpoints during ingest, and pins captures through query delivery. On restart it validates committed data before discarding incomplete trailing bytes. A drain failure keeps the lock until process exit.

To expand onto a second local directory, follow the [local volume expansion guide](docs/guides/local-volumes.md). Both registered directories are required at startup. Shared live backups cover both; standalone multi-volume live backup, stopped export, and upgrade verification are unavailable.

For v7.1.0 typed packing, fixture-specific capacity measurements, counters, and recovery behavior, see [packed checkpoints](docs/guides/packed-checkpoints.md). For live backup, scheduled verification, and restore on another host, follow the [backup and restore guide](docs/guides/backup-restore.md). For a same-host shared upgrade from v5.4.0, see the [v6.0.0 upgrade guide](docs/guides/upgrade-v6.md). For preflight, disk-full recovery, startup diagnostics, and restoring file access, see the [storage operations guide](docs/guides/storage-operations.md). For the paused-intake upgrade from v1.23.0, see the [v2.0.0 upgrade guide](docs/guides/upgrade-v2.md). For restored images see the [backup format](internal/backup/FORMAT.md) and [retained recovery contract](docs/adr/0035-tail-only-retained-recovery-contract.md).

## Documentation Index

- [HTTP and OCSF API](docs/guides/http-api.md) for request and response contracts
- [Shared mode](docs/guides/shared-mode.md) for project configuration, permissions, and per-project admission limits
- [Incident timeline](docs/guides/incident-timeline.md) for browser investigation and matching rules
- [Source following](docs/guides/source-following.md) for application files and Linux journals
- [OCSF event search](docs/guides/ocsf-events.md) for audit, SSH, HTTP, and source IP filters; [local mappings](docs/guides/ocsf-mappings.md) for custom formats and live shared-project updates
- [Local volume expansion](docs/guides/local-volumes.md) for two-directory setup and limitations
- [Backup and restore](docs/guides/backup-restore.md), [storage operations and recovery](docs/guides/storage-operations.md), [v2.0.0 upgrade](docs/guides/upgrade-v2.md), [shared v6.0.0 upgrade](docs/guides/upgrade-v6.md), and [monitoring](docs/guides/monitoring.md)
- [Pagination walkthrough](docs/examples/pagination/README.md), [response limits](docs/query-response-limits.md), and [query admission](docs/query-admission.md)
- [Packed checkpoints and event projections](docs/guides/packed-checkpoints.md) for storage and observability
- [Query captures and retirement](docs/guides/query-captures.md)
- [Request search](docs/guides/request-search.md) for exact service and request ID tracing
- [Searching raw logs for incident markers](docs/guides/raw-search.md) and [inferred pattern search](docs/guides/pattern-search.md)
- [Ingest and retries](docs/guides/ingest.md) for durable acknowledgments, concurrent writes, and ambiguous outcomes; [staged keyed retry design](docs/ingest-retries.md)
- [Exporter](cmd/bog-export/README.md) and [backup verifier](cmd/bog-verify/README.md)
- [System architecture](docs/architecture/SYSTEM.md) and [architecture decisions](docs/adr/0001-single-writer-retained-history.md)
