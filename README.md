# Bog

## Overview

Bog is a durable raw-log service for Linux. One process owns a local database and serves ingest, search, and a browser UI over HTTP. Standalone mode can span two registered local data directories and relies on a trusted network or authenticated access layer. Shared mode uses a private account file, HTTP Basic authentication, and per-project send, search, and export grants on a loopback listener.

## Highlights

- Share a private installation across projects with independent send, search, and export permissions.
- Durably acknowledge complete NDJSON batches and recover acknowledged logs after restart.
- Import and follow timestamped application log files and Linux journal entries, preserving their original timestamps and lines.
- Search raw lines by time and literal substring; walk a pinned snapshot with continuation cursors.
- Skip irrelevant checkpoint ranges and committed WAL frames when searching for selective nonempty literals, including one-byte markers, longer incident codes, and newly acknowledged logs. Eight-byte probes can distinguish longer codes even when their seven-byte fragments are common.
- Keep ordinary raw searches available when paginated captures fill their allowance, subject to the other query limits.
- Search indexed OCSF Process Activity, Account Change, Authentication, and HTTP Activity events derived from supported log lines, including Linux audit and OpenSSH public-key sign-ins. Define local mappings for your own formats without rebuilding Bog.
- Reconstruct an incident across local sources in a browser timeline, inspect neighboring raw lines and mapped fields, and download selected entries as an offline HTML report.
- Inspect database status, search history, and follow newly committed rows in the browser.
- Scrape OpenMetrics for storage headroom, write readiness, memory, and search duration.
- Expand a searchable history onto a second local directory while retaining access to older rows.
- Create and verify a single-directory live backup and restore it on another Linux host; check storage prerequisites and verify a stopped copy before a v1.23.0 upgrade.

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

The ingest returns 204 after durable commit. Open <http://127.0.0.1:8080/> for the UI. Stop the server with Ctrl-C; the process drains requests and storage before releasing its directory lock.

## CLI Flags

Build the commands with `go build ./cmd/bog`, `go build ./cmd/bog-export`, and `go build ./cmd/bog-verify`. Each command supports `-h`.

| Binary | Purpose | More information |
| --- | --- | --- |
| `bog` | Serve logs, check storage, or create, verify and restore backups | Flags below and [backup guide](docs/guides/backup-restore.md) |
| `bog-export` | Export a complete paginated query to NDJSON, optionally with a progress checkpoint | [Exporter guide](cmd/bog-export/README.md) |
| `bog-verify` | Verify a backup, compare it with a server, or run a restore drill | [Verifier guide](cmd/bog-verify/README.md) |

| `bog` flag | Default | Purpose |
| --- | --- | --- |
| `-data-dir` | `.` | Existing data directory |
| `-project-config` | empty | Enable shared mode using a private JSON account and project configuration |
| `-additional-data-dir` | empty | Register a second local directory for new writes; empty on first registration |
| `-backup-dir` | empty | Enable live backup publication into this existing directory |
| `-addr` | `127.0.0.1:8080` | HTTP listen address |
| `-check-storage` | `false` | Check Linux storage prerequisites and exit without serving |
| `-follow-file` | none | Follow a timestamped application log file; repeat for multiple files |
| `-follow-journal` | `false` | Import and follow the local Linux journal using `journalctl` |
| `-journal-file` | empty | Follow an explicit journal file; requires `-follow-journal` |
| `-ocsf-mappings` | empty | Load local OCSF projection rules from a JSON file at startup |
| `-export-stopped` | `false` | Export committed history from a stopped database as NDJSON and exit |
| `-verify-upgrade-from` | empty | Compare recovered history with an NDJSON reference before listening |
| `-storage-check-format` | `text` | Preflight output: `text` or `json` |
| `-startup-error-format` | `text` | Covered startup storage errors: `text` or `json` |
| `-query-max-response-bytes` | `33554432` | Maximum encoded NDJSON bytes per response |
| `-query-concurrency` | `8` | Maximum concurrent admitted queries |
| `-query-work-budget` | `1073741824` | Maximum work units per query |

For two-directory setup and its operational limits, see [local volume expansion](docs/guides/local-volumes.md). Backup subcommands use `bog backup -url URL -name NAME`, `bog verify-backup -backup BUNDLE`, and `bog restore-backup -backup BUNDLE -dest DIRECTORY`; see the backup guide for the complete procedure.

To import existing lines and follow new ones, see the [source following guide](docs/guides/source-following.md) for input formats, checkpoints, and recovery.

## HTTP & OCSF Query API

The routes below describe standalone mode. Shared mode exposes project operations under `/projects/<project>/` with Basic authentication and independent grants; its route inventory and restrictions are in the [shared-mode guide](docs/guides/shared-mode.md).

| Method and route | Purpose |
| --- | --- |
| `POST /ingest` | Append a validated NDJSON batch; 204 on durable success |
| `GET /query` | Search raw lines by time and substring, with optional snapshot pagination |
| `DELETE /query?cursor=TOKEN` | Release a paginated query capture |
| `GET /events` | Search supported indexed OCSF events |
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

Ingest accepts up to 4 MiB of UTF-8 NDJSON. Each nonblank object must contain exactly one string `ts` and one string `line`; timestamps are RFC3339 with an explicit zone and at most nine fractional digits. The whole batch is validated before writing. Invalid or empty batches return 400, oversized batches 413, and capacity or confirmed disk-full failures 503. An uncertain commit terminates the process; a lost response can leave the outcome unknown, and retries can duplicate rows. See [ingest retries](docs/ingest-retries.md).

`GET /query` requires RFC3339 `start` and `end` and accepts a case-sensitive literal `contains` and a `limit` (default 500, 1–1000). The half-open interval is `[start,end)`. Results are NDJSON ordered by timestamp and append order, including duplicates. Add `page=1` to start a snapshot walk and send each `Bog-Next-Cursor` as `cursor` with the same bounds and filter until the header is absent. Cursors are process-local. An invalid or mismatched cursor returns 400, and an expired capture returns 410. A byte-limited ordinary query can be short without a cursor, so use pagination for a complete walk. See the [pagination walkthrough](docs/examples/pagination/README.md), [response limits](docs/query-response-limits.md), and [query admission](docs/query-admission.md).

For rare incident markers such as `!`, `E7`, `E1234`, or the longer code `E1234567`, raw search can skip checkpoint ranges and committed WAL frames that cannot contain a nonempty literal. Eight-byte probes can prune longer codes even when their seven-byte fragments are common. This includes newly acknowledged rows that have not yet reached a checkpoint. Exact matching still decides the result; unavailable summaries fall back to scanning. See [raw search guidance](docs/guides/raw-search.md) for examples and limits.

Use `DELETE /query?cursor=TOKEN` when you finish or abandon a walk. Supply any cursor from that walk, including the one used to request its final page. Retirement uses only the cursor and returns an empty 204, including on repeats. Missing, malformed, or foreign cursors return 400 with `invalid cursor\n`, even when the request includes search bounds. After retirement, new continuations with the original bounds and filter return 410 with `query capture expired\n` and no next cursor. Requests already using the capture can finish before its slot becomes available.

For a step-by-step walk and retirement request, see [query captures](docs/guides/query-captures.md). Keep continuations on the issuing process; after a restart, begin a new walk.

When all capture slots are occupied, new paginated walks and event searches can return 503 `query capacity exhausted`. An ordinary raw query without `page` or `cursor` does not consume a retained capture slot and can still run, subject to concurrent query, scan, response and work limits. Retire unused walks to free capacity; see [query admission](docs/query-admission.md).

`/events` requires `start`, `end`, and `class_uid`; its optional `limit` has the same range. Filters are exact and case-sensitive, and all supplied filters must match.

| `class_uid` | Supported input | Optional filters |
| --- | --- | --- |
| `1007` | Linux audit `USER_CMD` | `activity_id` (1), `actor.user.uid`, `process.cmd_line`, `status_id` |
| `3001` | Linux audit `ADD_USER` and `DEL_USER` | `activity_id` (1 create, 6 delete), `actor.user.uid`, `user.uid`, `user.name`, `status_id` |
| `3002` | OpenSSH password and public-key sign-ins in traditional syslog | `user.name`, `status_id` |
| `4002` | Web requests in Common Log Format | `http_request.url.path`, `http_response.code` (100–599) |

```sh
curl 'http://127.0.0.1:8080/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z&class_uid=3002&user.name=ana&status_id=2&limit=10'
```

All classes also accept `src_endpoint.ip`, a single bare IPv4 or IPv6 address compared in canonical form. `status_id` is 1 for success and 2 for failure. Event rows include the original line and mapped `event` object. URL-encode filter values; HTTP paths preserve percent escapes and omit the query string. Event search returns a single response without a cursor and shares query admission and work limits. All ingested lines remain available to raw search, including lines that do not map to an event. Use `-ocsf-mappings` to project local formats into these same classes; rules also apply to retained history after restart. See the [OCSF event guide](docs/guides/ocsf-events.md) and [local mapping guide](docs/guides/ocsf-mappings.md) for formats and examples. If the first matching row cannot fit the response limit, search returns 422; exhausted query work returns 503.

Scrape `curl http://127.0.0.1:8080/metrics` for current gauges and search duration histograms. See the [monitoring guide](docs/guides/monitoring.md) for metric names, labels, and missing measurements.

## Browser UI

The root page shows health, write and event-search status, checkpoint compression, memory and disk measurements. It supports raw history search with next-page navigation, OCSF event filters and details, and a live tail of new committed rows. The Incident timeline searches an exact user, host, or request ID across supported lines, shows surrounding raw context, and offers pivots and Watch. Select entries and download an offline HTML incident report for handoff. See the [incident timeline guide](docs/guides/incident-timeline.md) for matching rules, reports, and limits. During event-index recovery the status indicates that raw search remains available. In standalone mode the UI uses the same unauthenticated listener as the API. In shared mode, authenticated users see projects for which they have search access.

## Storage & Recovery

Use a trusted, service-owned local filesystem and parent directory supporting advisory locking, atomic rename, file and directory sync, and powersafe overwrite. Keep the entire data directory together. Bog acquires an exclusive lock and validates durable authority before listening; it selects a retained generation and committed WAL suffix, advances checkpoints during ingest, and pins captures through query delivery. On restart it validates committed data before discarding incomplete trailing bytes. A drain failure keeps the lock until process exit.

To expand onto a second local directory, follow the [local volume expansion guide](docs/guides/local-volumes.md). Both registered directories are required at startup; live backup, stopped export, and upgrade verification do not support a multi-volume database.

For live backup, verification, and restore on another host, follow the [backup and restore guide](docs/guides/backup-restore.md). For preflight, disk-full recovery, startup diagnostics, and restoring file access, see the [storage operations guide](docs/guides/storage-operations.md). For the paused-intake upgrade from v1.23.0, see the [v2.0.0 upgrade guide](docs/guides/upgrade-v2.md). For restored images see the [backup format](internal/backup/FORMAT.md) and [retained recovery contract](docs/adr/0035-tail-only-retained-recovery-contract.md).

## Documentation Index

- [Shared mode](docs/guides/shared-mode.md) for project configuration, permissions, and operational limits
- [Incident timeline](docs/guides/incident-timeline.md) for browser investigation and matching rules
- [Source following](docs/guides/source-following.md) for application files and Linux journals
- [OCSF event search](docs/guides/ocsf-events.md) for audit, SSH, HTTP, and source IP filters; [local mappings](docs/guides/ocsf-mappings.md) for custom formats
- [Local volume expansion](docs/guides/local-volumes.md) for two-directory setup and limitations
- [Backup and restore](docs/guides/backup-restore.md), [storage operations and recovery](docs/guides/storage-operations.md), [v2.0.0 upgrade](docs/guides/upgrade-v2.md), and [monitoring](docs/guides/monitoring.md)
- [Pagination walkthrough](docs/examples/pagination/README.md), [response limits](docs/query-response-limits.md), and [query admission](docs/query-admission.md)
- [Query captures and retirement](docs/guides/query-captures.md)
- [Searching raw logs for incident markers](docs/guides/raw-search.md)
- [Ingest retry contract](docs/ingest-retries.md)
- [Exporter](cmd/bog-export/README.md) and [backup verifier](cmd/bog-verify/README.md)
- [System architecture](docs/architecture/SYSTEM.md) and [architecture decisions](docs/adr/0001-single-writer-retained-history.md)
