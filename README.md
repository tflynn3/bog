# Bog

**The SQLite of Logs — one ~19 MB Linux binary for 0-loss raw logs, log-aware compression, and optional OCSF search.**

![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go) ![Linux](https://img.shields.io/badge/platform-Linux-FCC624?logo=linux&logoColor=black) ![Release](https://img.shields.io/badge/release-v7.5.0-blue) ![0-Loss WAL](https://img.shields.io/badge/WAL-0--loss-success)

Bog is a local log database with an HTTP API and embedded browser UI. It keeps original lines searchable while deriving optional structured events. Standalone mode needs a trusted network or authenticated access layer; [shared mode](docs/guides/shared-mode.md) adds accounts and project permissions.

## Why Bog?

- **One process, useful tools.** Ingest, search, live tail, and investigate in a browser without assembling a distributed stack.
- **Acknowledgment means durable.** Complete batches reach the WAL before success; concurrent writers can share a sync. A lost response still has an unknown outcome.
- **Keep the original.** Log-aware checkpoints compress repeated shapes while preserving raw lines, including lines that do not map to events.
- **Find the signal.** Search literals, exact request IDs, inferred fields, or supported OCSF events; investigate changes across services on a timeline.

## Benchmarks

One measured run, not a universal ranking: Loghub OpenSSH, Apache, Linux and HDFS plus OCSF SSH and 40 planted rare needles; 1,000,000 rows (178.54 MB NDJSON), 1,000-row batches and 8 writers. Bog commit `6496f8987d30`, host `bog-linux-01`, measured 2026-12-02. The supplied record does **not** specify the host hardware; this is not a measurement of the v7.5.0 release commit. Disk ratio is input NDJSON size divided by stored size; higher is smaller.

| System | Ingest lines/s | Peak RSS MB | Acknowledged rows lost on kill -9 (of 5,000) | Disk MB / ratio | Auto OCSF |
| --- | ---: | ---: | ---: | ---: | --- |
| **Bog** | **1,270,747** | **52.86** | **0** | **18.73 / 9.53×** | Built-in projection |
| VictoriaLogs v1.55.0 | 2,206,668 | 247.64 | 5,000 | 21.90 / 8.15× | Not measured |
| ClickHouse 26.12.1.1370, MergeTree + ZSTD3 + tokenbf | 44,830 | 83.94 | 0 | 28.49 / 6.27× | Not measured |
| SQLite 3.40.1, WAL + FULL + FTS5 | 57,397 | 539.95 | 0 | 310.89 / 0.57× | Not measured |
| zstd -3 + ripgrep | 5,306,709 | 18.00 | Not measured | 22.14 / 8.06× | Not measured |
| zstd -19 + ripgrep | 51,653 | 18.00 | Not measured | 9.64 / 18.51× | Not measured |

The ingest figures have different acknowledgment and storage semantics: VictoriaLogs and ClickHouse use async buffering in this run, and flat-file compression is not durable database ingest. VictoriaLogs led Bog in ingest throughput; zstd -19 used less disk, and SQLite's FTS5 rare-needle search took 0.09 ms versus Bog's 0.38 ms. Bog's indexed OCSF query took 14.42 ms; competitor OCSF queries were not measured. Crash results describe this immediate-kill test, not every deployment or failure mode.

## How It Works

```mermaid
flowchart LR
    S["Files / journal followers"] --> W
    I["HTTP NDJSON ingest"] --> W["Group-commit WAL<br/>fdatasync before acknowledgment"]
    W --> C["Background columnar<br/>checkpoint compaction"]
    W --> O["Optional OCSF projection<br/>and index"]
    C --> O
    W --> Q["Search / live tail / embedded UI"]
    C --> Q
    O --> Q
```

File and journal followers write through the local ingest path; HTTP clients use `/ingest`. Raw search covers both retained checkpoints and newly committed WAL rows.

<a id="quickstart"></a>

## 30-Second Quickstart

On Linux with Go 1.27, build and start Bog on local storage:

```sh
go build ./cmd/bog
mkdir -m 700 ./data
./bog -data-dir ./data -check-storage
./bog -data-dir ./data -addr 127.0.0.1:8080
```

In another terminal, send a line and search it:

```sh
printf '%s\n' '{"ts":"2025-01-01T00:00:00.123456789Z","line":"hello"}' | curl -i -X POST http://127.0.0.1:8080/ingest --data-binary @-
curl 'http://127.0.0.1:8080/query?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&contains=hello&limit=10'
```

A `204` acknowledges the whole batch after durable commit. Search bounds are inclusive of `start` and exclusive of `end`. <a id="browser-ui"></a>Open <http://127.0.0.1:8080/> for the UI; stop Bog with Ctrl-C.

## Capabilities & Guides

| Explore | Start here |
| --- | --- |
| Operate Bog | [Operator guide](docs/guides/operator-guide.md) · [CLI reference](docs/reference/cli.md) · [Monitoring](docs/guides/monitoring.md) |
| Ingest and follow sources | [Ingest and retries](docs/guides/ingest.md) · [Files and journal](docs/guides/source-following.md) |
| Search raw logs | [HTTP API](docs/guides/http-api.md) · [Raw search](docs/guides/raw-search.md) · [Request tracing](docs/guides/request-search.md) · [Patterns and fields](docs/guides/pattern-search.md) |
| Investigate events | [OCSF events](docs/guides/ocsf-events.md) · [Local mappings](docs/guides/ocsf-mappings.md) · [Incident timeline](docs/guides/incident-timeline.md) |
| Capture and export | [Query captures](docs/guides/query-captures.md) · [Exporter](cmd/bog-export/README.md) |
| Protect and recover | [Storage operations](docs/guides/storage-operations.md) · [Local volumes](docs/guides/local-volumes.md) · [Backup and restore](docs/guides/backup-restore.md) · [Packed checkpoints](docs/guides/packed-checkpoints.md) |
| Deploy and upgrade | [Shared mode](docs/guides/shared-mode.md) · [Upgrade to v6](docs/guides/upgrade-v6.md) · [Upgrade to v2](docs/guides/upgrade-v2.md) |
| Architecture | [System](docs/architecture/SYSTEM.md) · [Architecture decisions](docs/adr/0001-single-writer-retained-history.md) |

The [HTTP API guide](docs/guides/http-api.md) covers route validation, pagination, status codes, and OCSF filters. A successful empty search only describes its requested range and snapshot; an error is not a miss.
