# CLI reference

Build on Linux with Go 1.27: `go build ./cmd/bog`. Run `./bog -h` for command help.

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
| `-ocsf` | `true` | Enable OCSF projection in standalone mode; `false` requires standalone mode without mappings |
| `-ocsf-mappings` | empty | Load local OCSF projection rules from a JSON file at startup |
| `-upgrade-receipt` | empty | Validate a rehearsed shared upgrade before recovery and listening |
| `-export-stopped` | `false` | Export committed history from a stopped database as NDJSON and exit |
| `-verify-upgrade-from` | empty | Compare recovered history with an NDJSON reference before listening |
| `-storage-check-format` | `text` | Preflight output: `text` or `json` |
| `-startup-error-format` | `text` | Covered startup storage errors: `text` or `json` |
| `-query-max-response-bytes` | `33554432` | Maximum encoded NDJSON bytes per response |
| `-query-concurrency` | `8` | Maximum concurrent admitted queries |
| `-query-work-budget` | `1073741824` | Maximum work units per query |


The `backup`, `verify-backup`, and `restore-backup` subcommands manage backup bundles; `prepare-upgrade` rehearses a shared upgrade. See [backup and restore](../guides/backup-restore.md) and [upgrade to v6](../guides/upgrade-v6.md) for commands and constraints. For the other binaries, see [bog-export](../../cmd/bog-export/README.md) and [bog-verify](../../cmd/bog-verify/README.md).

## Backup and upgrade subcommands

These flags belong after the subcommand, rather than on the server invocation.
Run `./bog <subcommand> -h` for usage and see the linked guides for the
required storage and recovery conditions.

| Command | Flags | Purpose |
| --- | --- | --- |
| `bog backup` | `-url`, `-name` | Request a live backup from a configured server. |
| `bog verify-backup` | `-backup` | Verify a backup bundle. |
| `bog restore-backup` | `-backup`, `-dest`, `-additional-data-dir` | Restore a bundle into destination directories. |
| `bog prepare-upgrade` | `-backup`, `-work-dir` | Rehearse a shared upgrade in an empty private work directory. |

Build the independent operator tools with `go build ./cmd/bog-export` and
`go build ./cmd/bog-verify`. Their command-specific flags, exit statuses,
and examples are in the [exporter](../../cmd/bog-export/README.md) and
[verifier](../../cmd/bog-verify/README.md) guides. The exporter walks a live
query snapshot; the verifier reads an immutable backup and can compare it
with a separately restored server.

## Choosing an operator command

| Task | Command | Result and boundary |
| --- | --- | --- |
| Export a live raw search | `bog-export` | Walks one server snapshot into NDJSON; check the exit status before treating output as complete. |
| Verify a bundle offline | `bog-verify verify` | Checks an immutable backup and reports its recovery point. |
| Compare a restored server | `bog-verify compare` | Compares the backup with a separately restored, write-paused server over a selected query range. |
| Rehearse restart parity | `bog-verify drill` | Compares before and after an operator-controlled restart of the restored server. |

For example, after building the tools and starting the quickstart server:

```sh
./bog-export -url http://127.0.0.1:8080 \
  -start 2025-01-01T00:00:00Z -end 2025-01-02T00:00:00Z \
  -contains hello > rows.ndjson
```

A nonzero exit can leave partial output. The [exporter guide](../../cmd/bog-export/README.md) covers resumable exports and their output reconciliation requirements; the [verifier guide](../../cmd/bog-verify/README.md) covers comparison, drill, and exit statuses.
