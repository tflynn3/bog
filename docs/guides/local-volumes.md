# Expand local storage

Bog v3.3 can serve one searchable history across two local data directories. The original retains its committed history; the additional directory receives new writes. Raw search, OCSF events and the incident timeline search both members in timestamp and combined append order. Live tail follows new commits on the active additional directory.

## Register a second directory

Stop Bog before expansion. Prepare an empty additional directory on trusted, service-owned local storage. Both filesystems need advisory locking, atomic rename, file and directory sync, and powersafe overwrite. For example, with the existing database in `./data`:

```sh
mkdir -m 700 ./data-extra
./bog -data-dir ./data -additional-data-dir ./data-extra -addr 127.0.0.1:8080
```

Use the same two directories in the same roles on every subsequent start. Bog locks both directories and records their canonical paths and identities; a missing, moved, replaced, or mismatched member prevents startup. Keep each membership record with its storage files. If registration is interrupted, retry with the same directories; do not remove membership records or storage files to force startup. See [ADR 0060](../adr/0060-local-volume-membership.md) for registration and recovery details.

The active additional filesystem determines write readiness and available-space reporting. Source followers use their additional-directory checkpoint when present and otherwise inherit the original checkpoint. Both directories remain locked until storage drains. See [storage operations](storage-operations.md) and [source following](source-following.md) for recovery guidance.

## Plan backup before expanding

Live backup cannot capture a recovery point spanning both members. With `-backup-dir` configured, a valid `POST /backups` request on a multi-volume database returns 503 and creates no bundle. `-export-stopped` and `-verify-upgrade-from` also refuse a registered multi-volume database, including when only one member is supplied; they exit without opening a listener or writing output. The HTTP query exporter remains available against the running server, but is not a database backup. Create and verify a [single-directory backup](backup-restore.md) before expanding if you need that recovery point.
