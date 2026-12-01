# Storage operations and recovery

Bog runs on Linux with one writer per data directory. Run it as the service user on a trusted local filesystem; protect the directory and its files from other writers. Writable storage files must be regular files with exactly one link. Keep the complete directory together, including authority, checkpoint, segment, and WAL files.

For a database expanded across two local directories, keep both members and their membership records together and use the same directory roles at every start. See [local volume expansion](local-volumes.md) for setup and restrictions.

## Preflight before startup

Stop Bog and run the check as the service user against the existing directory:

```sh
./bog -data-dir /path/to/data -check-storage
./bog -data-dir /path/to/data -check-storage -storage-check-format=json
```

The check acquires the same exclusive directory lock, uses temporary files to test file sync, atomic replacement and `renameat2(RENAME_NOREPLACE)`, and syncs the data directory and its immediate parent. The service user needs read, write and search access to the data directory and read and search access to its parent. Existing storage files are untouched; the check exits before recovery or listener setup. It does not verify that existing WAL files can be opened or that their contents are valid.

Text success is printed to stdout with exit 0; text failure goes to stderr with exit 1. JSON results go to stdout on both success and failure, with `data_dir` and `status`; failures also include `reason`, `operation`, and `next_step`. Scripts should use the exit status and structured fields. Stop the process holding the lock before retrying a lock failure.

## Startup failures

Normal startup opens and validates storage before binding the listener. For covered storage failures Bog exits 1 and reports the directory, operation and corrective action on stderr. Request a machine-readable report with:

```sh
./bog -data-dir /path/to/data -startup-error-format=json
```

A covered failure is a newline-terminated JSON object with `data_dir`, `status` (`failed`), `reason`, `operation`, and `next_step`. For example, insufficient space while preparing the bootstrap WAL can report:

```json
{"data_dir":"/path/to/data","status":"failed","reason":"insufficient_space","operation":"prepare_bootstrap_wal","next_step":"Free space on the data filesystem and retry."}
```

JSON formatting applies to covered storage errors; other startup errors can still be reported as text. Follow the reported operation and next step, then retry as the service user. A successful preflight is not a substitute for recovery validation.

### Access to acknowledged logs

If permissions prevent opening existing ordinary WAL files, preserve the files and restore access for the service owner before retrying:

| Reason | Operation | Corrective action |
| --- | --- | --- |
| `parent_access_denied` | `open_data_directory_parent` | Grant the service user read and search access to the immediate parent. |
| `storage_file_access_denied` | `open_existing_wal` | Restore owner read and write access on `bog.wal`. |
| `storage_file_access_denied` | `open_commit_marker` | Restore owner read access on `bog.commit`. |

Do not delete or recreate these files to bypass an access failure: the WAL and its commit marker contain acknowledged data and its durable boundary. Other permission failures identify their own operation and next step. Investigate ownership, permissions and filesystem state before changing access.

## Disk full and recovery

A confirmed disk-full append rolls back and returns 503 `disk full`; health and raw queries remain available. Free space on the data filesystem so writes can resume. Inspect `/ready` and `/statusz` for current readiness and write status. If event indexing is recovering after restart, the UI reports that event search is recovering while raw search remains available. If startup itself cannot prepare storage, it fails before listening; use the startup diagnostic and free space before retrying.

An uncertain commit or rollback fences the owner and terminates the process; the affected request's outcome is unknown. Do not assume a retry is deduplicated. See [ingest retries](../ingest-retries.md).

## Checkpoint storage

Bog automatically packs eligible checkpoint blocks while preserving the original lines. Inspect `/checkpointz` and see [packed checkpoints](packed-checkpoints.md) for the counters, fallback behavior, and derived event indexes.

## Upgrade

For a same-host shared upgrade from v5.4.0, follow the [v6.0.0 upgrade guide](upgrade-v6.md). For an upgrade from v1.23.0, pause intake and verify a separate stopped copy before switching service; follow the [v2.0.0 upgrade guide](upgrade-v2.md).

## Restart and restore

Bog validates selected retained authority and committed frames before serving. It advances checkpoints as new data arrives and retains old generations while readers hold captures. For an ordinary WAL, a populated WAL requires its valid commit marker. Do not remove storage artifacts to force startup after corruption or an ambiguous layout; preserve them for diagnosis.

For a live backup and a restore to a separate service-owned directory, follow the [backup and restore guide](backup-restore.md); retain the original bundle and start Bog on the restored directory. See the [backup format](../../internal/backup/FORMAT.md), [verifier guide](../../cmd/bog-verify/README.md), and [retained recovery contract](../adr/0035-tail-only-retained-recovery-contract.md). A cursor belongs to its issuing process and snapshot; after restart begin a fresh `page=1` walk.
