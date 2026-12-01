# Upgrade a shared installation to v6.0.0

This same-host procedure rehearses a v5.4.0 shared backup with the v6.0.0 candidate while the existing server continues collecting. It then stops the old server briefly and starts the candidate against the live directories. It supports one directory or a registered pair. For standalone upgrades from v1.23.0, use the [v2 upgrade guide](upgrade-v2.md).

## Prepare while the server is running

1. Keep the existing binary and service configuration available. Obtain a completed shared backup from this installation and verify it as described in [backup and restore](backup-restore.md#shared-installations). Record its `rows` and `recovery_point`; protect the bundle because it contains logs and account settings.
2. On the same Linux host, create an empty, service-owned directory with mode 0700 for rehearsal. It must be separate from the bundle and live volume trees, including mount aliases. Keep those trees and mount topology stable during rehearsal and allow enough space for restored copies. Run the candidate as the service user. Store the receipt outside the work directory, in a private location:

   ```sh
   mkdir -m 700 ./upgrade-work
   umask 077
   ./bog-v6 prepare-upgrade -backup ./backups/shared-001 -work-dir ./upgrade-work > ./upgrade-receipt.json
   ```

   Check the exit status before using the receipt; discard it on failure. Successful output is one JSON object. Compare its `rows` and `recovery_point` with the backup receipt. The command verifies and restores the bundle into temporary scratch, recovers every project, and removes its scratch before success. It starts no listener or followers and does not lock the live source. The old service can continue ingesting and serving queries.

3. Preserve the candidate binary and receipt. The receipt binds that exact executable, the ordered live volume paths and identities, and effective project settings and mappings. It describes the backup's recovery point; later acknowledged writes remain in the live installation and are recovered at startup. If the candidate, volume identity, account or project settings, or effective mapping changes, create a new backup and rehearse again.

## Switch and check

Stop the old service cleanly and wait for it to release its locks. Start the same candidate with the existing shared configuration, data paths and other service flags, adding `-upgrade-receipt`. For example, for a single-directory installation:

```sh
./bog-v6 -data-dir ./shared-data -project-config ./projects.json \
  -upgrade-receipt ./upgrade-receipt.json -addr 127.0.0.1:8080
```

For a registered pair, also pass `-additional-data-dir` with its existing path and role. Preserve any backup scheduling flags already in use. Before writable recovery and listening, Bog checks the receipt against the candidate, locked volume identities and effective settings; a mismatch prevents startup. Check the process, `GET /healthz`, monitor-authenticated `GET /statusz`, and representative project queries and ingestion before returning traffic. Existing cursors belong to the old process; start new searches.

If the receipt check fails, investigate the diagnostic and rehearse again against a current backup. The check runs before writable recovery, so the previous version can still be restarted after such a failure. Keep the verified backup and old binary according to your rollback policy. Once the new service accepts writes, rolling back to an earlier backup alone omits later writes; plan recovery accordingly. See [storage operations](storage-operations.md) for startup and disk diagnostics.
