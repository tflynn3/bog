# Expand local storage

Bog can serve searchable history across two local data directories. The original retains its committed history, and the additional directory receives new writes. Raw search, OCSF events and the incident timeline search both members in timestamp and combined append order. Live tail follows new commits on the active additional directory.

## Register a second directory

Stop Bog before expansion. Prepare an empty additional directory on trusted, service-owned local storage. Both filesystems need advisory locking, atomic rename, file and directory sync, and powersafe overwrite. For example, with the existing database in `./data`:

```sh
mkdir -m 700 ./data-extra
./bog -data-dir ./data -additional-data-dir ./data-extra -addr 127.0.0.1:8080
```

Use the same two directories in the same roles on every subsequent start. Bog locks both directories and records their canonical paths and identities; a missing, moved, replaced, or mismatched member prevents startup. Keep each membership record with its storage files. If registration is interrupted, retry with the same directories; do not remove membership records or storage files to force startup. See [ADR 0060](../adr/0060-local-volume-membership.md) for registration and recovery details.

For a shared installation, include `-project-config` when registering the additional directory and on every subsequent start. Registration binds the project IDs and the storage directory identity and append boundary for each original project. Each project writes to its own storage under the additional directory.

The active additional filesystem determines write readiness and available-space reporting. Source followers use their additional-directory checkpoint when present and otherwise inherit the original checkpoint. Both directories remain locked until storage drains. See [storage operations](storage-operations.md) and [source following](source-following.md) for recovery guidance.

## Back up and restore both directories

Bog 5.0 can back up both directories of a shared installation at one recovery point while intake continues. Enable `-backup-dir` and use the shared `POST /backups` endpoint with an account that has the independent backup permission. Restore a paired bundle to two fresh directories and start Bog with both paths and the recovered config. See [live backup and restore](backup-restore.md).

On a standalone multi-volume database, a valid `POST /backups` returns 503 and creates no bundle. Create and verify a standalone backup before expanding if you need that recovery point. `-export-stopped` and `-verify-upgrade-from` refuse registered multi-volume databases, including when only one member is supplied. Both commands exit without opening a listener or writing output.
