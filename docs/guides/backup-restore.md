# Live backup and restore

Bog captures committed history while ingest continues. Each backup represents one recovery point, and the server pins the captured storage until publication completes. Run the server and commands on Linux with trusted, service-owned local storage.

Bog 5.0 supports live backup of a shared installation across its primary directory and its registered additional directory, if present. A shared bundle contains the committed history of every configured project, the startup account and project settings, and the exact OCSF mapping files loaded at startup. A standalone listener has no built-in authentication. Restrict access to it when enabling backup creation. Standalone live backup supports a single data directory. On a two-directory standalone database, a valid `POST /backups` returns 503 with `live backup unavailable for multi-volume database`. See [local volume expansion](local-volumes.md) for stopped command behavior.

## Create and verify a backup

Build `bog` with `go build ./cmd/bog`. Create the data and backup parent directories before starting the server; the parent must support advisory locks, atomic rename, and directory sync. For example, on the source host:

```sh
mkdir -m 700 ./data ./backups
./bog -data-dir ./data -backup-dir ./backups -addr 127.0.0.1:8080
```

In another terminal on that host, create a named bundle and verify it:

```sh
./bog backup -url http://127.0.0.1:8080 -name snapshot-001
./bog verify-backup -backup ./backups/snapshot-001
```

Each successful command prints a JSON receipt with `rows` and `recovery_point`. Compare these fields to confirm that verification describes the captured recovery point. The name must be a single local directory basename, not `.` or `..` or a name in the reserved `.bog-backup-v1-` namespace. The destination must be absent or an empty directory; a populated destination is never overwritten. The server admits one backup at a time, independently of ingest and queries.

The equivalent HTTP request is available only when `-backup-dir` is configured:

```sh
curl -i -X POST http://127.0.0.1:8080/backups \
  -H 'Content-Type: application/json' \
  --data '{"name":"snapshot-002"}'
```

Successful publication returns 201 and the receipt. Invalid names return 400, an oversized request 413, and a concurrent or unavailable backup 503. A publication error can return 500; if publication is uncertain, inspect and verify the destination before retrying. The server publishes through private staging and does not overwrite a completed bundle. See the [backup format](../../internal/backup/FORMAT.md) for publication and recovery details.

### Shared installations

Start the loopback listener with `-project-config` and `-backup-dir`. For a registered pair, also pass `-additional-data-dir` in its usual role. In the private project config, give the backup operator a password and `"backup": true`. This permission is independent of project grants, so a backup-only account can use `"grants": {}`. Missing or invalid Basic credentials receive 401, authenticated accounts without the permission receive 403, and an authorized `GET /backups` receives 405 with `Allow: POST`.

Use the authenticated HTTP endpoint to create the backup. This example prompts for the operator password.

```sh
curl -i --user operator -X POST http://127.0.0.1:8080/backups \
  -H 'Content-Type: application/json' \
  --data '{"name":"shared-001"}'
./bog verify-backup -backup ./backups/shared-001
```

The receipt gives one `recovery_point` and the total `rows` across all projects and directories. Keep the bundle private on both hosts. It includes the passwords stored in the project config as well as committed log data.

## Transfer and restore

Copy the entire verified bundle to the destination Linux host using a trusted transfer method. Preserve the source bundle and verify the copied bundle before restoring. The destination's parent must exist on a trusted local filesystem; the destination itself must be absent or empty. For example, after copying the bundle to `./snapshot-001`:

```sh
./bog verify-backup -backup ./snapshot-001
./bog restore-backup -backup ./snapshot-001 -dest ./restored-data
./bog -data-dir ./restored-data -check-storage
./bog -data-dir ./restored-data -addr 127.0.0.1:8080
```

For a shared backup, restore to a fresh service-owned 0700 directory, or supply an absent destination with an existing parent. The restore writes `projects.json` with mode 0600 and sets mapping paths to the restored copies. Use that config to start the shared listener. The original config and mapping files are unnecessary on the replacement host.

```sh
./bog restore-backup -backup ./shared-001 -dest ./restored-data
./bog -data-dir ./restored-data -project-config ./restored-data/projects.json -addr 127.0.0.1:8080
```

For a shared backup from two registered directories, use two fresh service-owned destinations on the desired local filesystems:

```sh
./bog restore-backup -backup ./shared-001 -dest ./restored-data -additional-data-dir ./restored-extra
./bog -data-dir ./restored-data -additional-data-dir ./restored-extra -project-config ./restored-data/projects.json -addr 127.0.0.1:8080
```

Use both restored paths in the same roles on subsequent starts. After an interrupted restore, retry with the same bundle and the same destinations. An incomplete restore prevents the listener from opening until publication finishes.

Compare the verification and restore receipts with the source receipt. Use a trusted bundle and verify it on the destination host. Ensure the restored directories and their parents are accessible to the service user. Arrange separately for logs that arrived after the recovery point. Start a fresh paginated query after restart or restore because cursors belong to the issuing process.

For startup diagnostics and disk-full recovery, see [storage operations](storage-operations.md). For the paused-intake upgrade from v1.23.0, see the [upgrade guide](upgrade-v2.md).
