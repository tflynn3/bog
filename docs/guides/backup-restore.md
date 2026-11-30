# Live backup and restore

Bog v2.3.0 can capture committed history while ingest continues. A backup represents a single recovery point, not subsequent writes. The server pins its captured storage until publication completes. Run the server and commands on Linux with trusted, service-owned local storage. The HTTP listener has no built-in authentication; restrict access to it, especially when enabling backup creation.

Live backup supports single-directory databases only. For a registered two-directory database, a valid `POST /backups` request returns 503 with `live backup unavailable for multi-volume database`; no bundle is created. Stopped export and upgrade verification also refuse multi-volume databases. See [local volume expansion](local-volumes.md) before expanding.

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

## Transfer and restore

Copy the entire verified bundle to the destination Linux host using a trusted transfer method. Preserve the source bundle and verify the copied bundle before restoring. The destination's parent must exist on a trusted local filesystem; the destination itself must be absent or empty. For example, after copying the bundle to `./snapshot-001`:

```sh
./bog verify-backup -backup ./snapshot-001
./bog restore-backup -backup ./snapshot-001 -dest ./restored-data
./bog -data-dir ./restored-data -check-storage
./bog -data-dir ./restored-data -addr 127.0.0.1:8080
```

Compare the verification and restore receipts with the source receipt. Verification checks integrity, but checksums do not authenticate an untrusted bundle. Ensure the restored directory and its parent are accessible to the service user. A restore contains the captured committed history; arrange separately for logs that arrived after the recovery point. Start a fresh paginated query after restart or restore because cursors belong to the issuing process.

For startup diagnostics and disk-full recovery, see [storage operations](storage-operations.md). For the paused-intake upgrade from v1.23.0, see the [upgrade guide](upgrade-v2.md).
