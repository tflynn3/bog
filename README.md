# Bog

## Overview

Bog is a Linux log database with an HTTP API and embedded browser UI. This guide describes the behavior shipped through v8.3.0. It stores original log lines durably and makes newly acknowledged and retained history searchable. Standalone mode needs a trusted network or an authenticated access layer; [shared mode](docs/guides/shared-mode.md) adds accounts and project permissions.

## Highlights

- Ingest NDJSON or follow application files and the Linux journal. A successful ingest acknowledges a whole durable batch; a lost response leaves its outcome unknown.
- Search raw literals, exact service and request IDs, inferred patterns and fields, or supported OCSF events across committed WAL and retained checkpoints. Narrow time windows and selective literals can reduce search work while writes and backfills continue.
- Investigate entries and context on a timeline, including new and rising patterns across shared projects.
- Preserve raw lines in packed checkpoints; optional event projections and indexes can be rebuilt from authoritative data. Retained searches cover archived history and the committed write-ahead log.
- Operate with readiness and status endpoints, backups, export, and verification tools.

## Quickstart

On Linux with Go 1.27, build and start Bog on local storage:

```sh
go build ./cmd/bog
mkdir -m 700 ./data
./bog -data-dir ./data -check-storage
./bog -data-dir ./data -addr 127.0.0.1:8080
```

In another terminal, send and search a line:

```sh
printf '%s\n' '{"ts":"2025-01-01T00:00:00.123456789Z","line":"hello"}' | curl -i -X POST http://127.0.0.1:8080/ingest --data-binary @-
curl 'http://127.0.0.1:8080/query?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&contains=hello&limit=10'
```

The query returns the original line as NDJSON. A `204` acknowledges the batch after durable commit; if the response is lost, retrying can duplicate it. Query bounds include `start` and exclude `end`. Open <http://127.0.0.1:8080/> for the UI; stop Bog with Ctrl-C.

## CLI Flags

| Binary | Purpose | Reference |
| --- | --- | --- |
| `bog` | Serve, check storage, manage backups, and prepare upgrades | [CLI reference](docs/reference/cli.md) |
| `bog-export` | Export a snapshot query as NDJSON | [Exporter](cmd/bog-export/README.md) |
| `bog-verify` | Verify backups and compare or drill a restored server | [Verifier](cmd/bog-verify/README.md) |

| Common `bog` flag | Default | Purpose |
| --- | --- | --- |
| `-data-dir` | `.` | Existing data directory |
| `-addr` | `127.0.0.1:8080` | HTTP listen address |
| `-check-storage` | `false` | Check storage prerequisites and exit |
| `-project-config` | empty | Enable shared mode with a private configuration |
| `-follow-file` | none | Follow an application log file; repeatable |
| `-follow-journal` | `false` | Follow the Linux journal |
| `-ocsf` | `true` | Enable standalone OCSF projection |
| `-ocsf-mappings` | empty | Load local projection rules |

Build the operator commands with `go build ./cmd/bog-export` and `go build ./cmd/bog-verify`. See the [full flag and subcommand reference](docs/reference/cli.md) for defaults and constraints.

## HTTP & OCSF Query API

| Route | Use |
| --- | --- |
| `POST /ingest` | Commit a batch of timestamped NDJSON lines |
| `GET /query` | Search raw lines; optional snapshot pagination |
| `DELETE /query?cursor=TOKEN` | Retire a snapshot walk; returns an empty `204` for a valid cursor |
| `GET /query/requests` | Search by exact service and request ID |
| `GET /events` | Search supported OCSF classes and fields |
| `GET /patterns`, `GET /patterns/rows` | Explore inferred patterns and fields |
| `GET /tail` | Stream newly committed rows |
| `GET /healthz`, `/ready`, `/statusz`, `/checkpointz`, `/metrics` | Check liveness, readiness and operational status |

The table describes standalone routes. For a complete raw result, use a paginated snapshot or the exporter. An empty result applies to the requested range and captured view. See the [HTTP API guide](docs/guides/http-api.md) for validation, pagination, event filters, and response codes, and [shared mode](docs/guides/shared-mode.md) for authenticated project routes.

Send an OpenSSH sign-in and find its OCSF Authentication event:

```sh
printf '%s\n' '{"ts":"2025-01-01T00:00:01Z","line":"Jan  1 00:00:01 edge sshd[42]: Accepted password for ana from 192.0.2.10 port 2222 ssh2"}' |
  curl -i http://127.0.0.1:8080/ingest --data-binary @-
curl 'http://127.0.0.1:8080/events?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&class_uid=3002&user.name=ana&status_id=1&limit=10'
```

The event response includes the original line and its projection. [OCSF event guide](docs/guides/ocsf-events.md)

## Browser UI

Open `/` to search original lines and projected events, tail new writes, and investigate logs. The [incident timeline](docs/guides/incident-timeline.md) shows matches with context and supports investigation across authorized projects. Shared installations require authentication and appropriate project grants.

## Storage & Recovery

Bog uses a service-owned local filesystem and a durable WAL. Checkpoints preserve original lines; searches include the committed suffix. Follow the [storage operations guide](docs/guides/storage-operations.md) for prerequisites and disk-full recovery, [local volumes](docs/guides/local-volumes.md) for expansion, and [backup and restore](docs/guides/backup-restore.md) for recovery. Standalone live backup refuses a multi-volume database; shared backups cover both members. Packed storage is workload-dependent: size the full database, including WAL, indexes, and maintenance space, rather than assuming a compression ratio.

## Documentation Index

| Topic | Guides |
| --- | --- |
| Operations | [Operator guide](docs/guides/operator-guide.md) · [Monitoring](docs/guides/monitoring.md) · [CLI reference](docs/reference/cli.md) |
| Ingest | [Ingest and retries](docs/guides/ingest.md) · [Source following](docs/guides/source-following.md) |
| Search | [HTTP API](docs/guides/http-api.md) · [Raw search](docs/guides/raw-search.md) · [Request search](docs/guides/request-search.md) · [Patterns](docs/guides/pattern-search.md) · [Query captures](docs/guides/query-captures.md) |
| Events | [OCSF events](docs/guides/ocsf-events.md) · [Local mappings](docs/guides/ocsf-mappings.md) · [Incident timeline](docs/guides/incident-timeline.md) |
| Storage | [Storage operations](docs/guides/storage-operations.md) · [Local volumes](docs/guides/local-volumes.md) · [Backup and restore](docs/guides/backup-restore.md) · [Packed checkpoints](docs/guides/packed-checkpoints.md) |
| Deploy and upgrade | [Shared mode](docs/guides/shared-mode.md) · [Upgrade to v6](docs/guides/upgrade-v6.md) · [Upgrade to v2](docs/guides/upgrade-v2.md) |
| Benchmarks and release | [Linux benchmark and release stewardship](docs/guides/benchmark-release.md) · [Release verifier](verify/release/README.md) |
| Architecture | [System](docs/architecture/SYSTEM.md) · [Architecture decisions](docs/adr/0001-single-writer-retained-history.md) |
