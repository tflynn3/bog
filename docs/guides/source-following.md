# Import and follow log sources

Bog v2.1.0 can import existing entries and follow new entries from regular application log files and the Linux journal. Sources use the same durable append path as HTTP ingestion. Run on Linux with a service-owned data directory and enough access to read the sources. The HTTP listener has no built-in authentication; keep it on a trusted network or behind an authenticated access layer.

## Application files

Each file must already exist and be a regular file. Each complete UTF-8 line must begin with an RFC3339 timestamp with an explicit zone and at most nine fractional digits, followed by a space. Bog uses that timestamp and retains the entire line, including the timestamp, without the terminating LF. A line may be at most 256 KiB; an incomplete final line waits for its LF.

For example, create a source and start Bog:

```sh
mkdir -m 700 ./data
printf '%s\n' '2026-01-02T03:04:05Z service started' > ./app.log
./bog -data-dir ./data -addr 127.0.0.1:8080 -follow-file ./app.log
```

In another terminal, append a line and search the interval:

```sh
printf '%s\n' '2026-01-02T03:04:06Z request completed' >> ./app.log
curl 'http://127.0.0.1:8080/query?start=2026-01-02T03:04:00Z&end=2026-01-02T03:05:00Z&contains=request'
```

Repeat `-follow-file` for different files. Bog reads from the beginning on first use and resumes at its saved LF byte offset on restart. The configured path is resolved to an absolute path; the checkpoint also binds the device and inode. Supplying the same file twice, replacing it, or truncating it below the saved offset is an error. Plan log rotation with operator intervention rather than assuming Bog follows a replacement file automatically.

## Linux journal

`journalctl` must be installed and the Bog process must have permission to read the selected journal. To import available local entries and follow new ones:

```sh
./bog -data-dir ./data -addr 127.0.0.1:8080 -follow-journal
```

To select an explicit journal file, add `-journal-file /path/to/system.journal` alongside `-follow-journal`. Bog stores the journal realtime timestamp and the UTF-8 `MESSAGE` as the raw line. It resumes using a saved journal cursor and requires the resume anchor to remain available. Local journal and explicit file selections have separate checkpoints.

## Checkpoints and recovery

Source checkpoints live in the data directory (`bog-follow-*.json` for files and `bog-journal-*.json` for journals); keep them with the database. Bog publishes a pending checkpoint before appending and the completed position after a successful append. A confirmed capacity or disk-full refusal restores the old position and retries after a delay. Source workers start after recovery and upgrade verification, and stop before storage closes. Offline storage checks and stopped exports do not open sources.

An uncertain append or failure to publish a completed checkpoint can leave a pending position. Bog stops on a source worker failure, and a pending checkpoint prevents automatic resumption: the line may already have been committed. Preserve the data directory and source, inspect the error and reconcile the source position against committed history before resuming. Blindly deleting or resetting a checkpoint can duplicate data or skip it. Likewise, investigate an unavailable journal anchor, changed file identity, truncation, malformed timestamp, invalid UTF-8, or an oversized line before restarting.

See [storage operations](storage-operations.md) for storage diagnostics and [ingest retries](../ingest-retries.md) for ambiguous append outcomes.
