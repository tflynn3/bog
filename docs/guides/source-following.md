# Import and follow log sources

Bog can import existing entries and follow new entries from regular application log files and the Linux journal. Sources use the same durable append path as HTTP ingestion. Run on Linux with a service-owned data directory and enough access to read the sources. Standalone HTTP has no built-in authentication; keep it on a trusted network or behind an authenticated access layer. Shared mode uses authenticated project routes.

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

Repeat `-follow-file` for different files. Bog reads from the beginning on first use and resumes at its saved LF byte offset on restart. The configured path is resolved to an absolute path; the checkpoint also binds the device and inode. Supplying the same file twice or truncating it below the saved offset is an error.

## File rotation

For rename-and-replace rotation, keep the old file available until Bog has drained it. While running, Bog keeps its old descriptor open across a gap where the configured path is missing. It reads complete lines from that descriptor, then validates the regular replacement at the configured path, saves its identity at offset zero, and follows it. A partial line on the old file is not committed before the handoff; finish lines with LF before rotation. Avoid copy-truncate rotation: truncation below the committed offset requires intervention. A replacement that duplicates another followed file is an error.

On restart, Bog looks for the checkpointed device and inode at the configured path or among regular sibling files. Keep the renamed file in that directory until its complete lines have been consumed and the replacement selected. If the checkpointed file is missing, Bog pauses that source instead of consuming the replacement. Other ingestion and committed-history searches remain available. `GET /statusz` reports it in `file_follow_errors` with `reason` `previous_file_missing`, the configured `path`, and `committed_offset_bytes`; shared status also identifies the `project` and requires a monitor account.

To recover a paused source, preserve the checkpoint and locate the original file with its identity and contents intact. Restore it to the configured path or a regular sibling in the same directory, then restart Bog so it can resolve and drain the saved position before switching to the replacement. If the original cannot be recovered, reconcile the missing data and saved position against committed history before deciding how to resume; resetting a checkpoint blindly can skip or duplicate lines.

## Linux journal

`journalctl` must be installed and the Bog process must have permission to read the selected journal. To import available local entries and follow new ones:

```sh
./bog -data-dir ./data -addr 127.0.0.1:8080 -follow-journal
```

To select an explicit journal file, add `-journal-file /path/to/system.journal` alongside `-follow-journal`. Bog stores the journal realtime timestamp and the UTF-8 `MESSAGE` as the raw line. It resumes using a saved journal cursor and requires the resume anchor to remain available. Local journal and explicit file selections have separate checkpoints.

## Assign sources to shared projects

In shared mode, configure sources under `project_options` in the private project configuration file instead of using the standalone follower flags. For example, add this member alongside `projects` and `accounts` in the [shared-mode configuration](shared-mode.md#configure-and-start):

```json
"project_options": {
  "operations": {
    "follow_files": ["/var/log/myapp/app.log"],
    "follow_journal": true,
    "follow_journals": ["/var/log/myapp/archive.journal"]
  }
}
```

`follow_files` lists application files, `follow_journal` selects the local journal, and `follow_journals` lists explicit journal files. Each source is appended to its named project; options must reference a declared project. Paths must be readable by the service, and files must meet the format and identity rules above. The same application file cannot be assigned twice, even across projects. Configure a journal selection only once per project. Restart Bog to apply changes.

Source checkpoints are stored with the corresponding project owner beneath `bog.projects`. Keep them with that project’s data. The recovery cautions below apply to shared sources too; moving a source to another project does not transfer its checkpoint. See [shared mode](shared-mode.md) for authentication, project access, and per-project OCSF mappings.

## Checkpoints and recovery

Standalone source checkpoints live in the data directory (`bog-follow-*.json` for files and `bog-journal-*.json` for journals); keep them with the database. Bog publishes a pending checkpoint before appending and the completed position after a successful append. A confirmed capacity or disk-full refusal restores the old position and retries after a delay. Source workers start after recovery and upgrade verification, and stop before storage closes. Offline storage checks and stopped exports do not open sources.

An uncertain append or failure to publish a completed checkpoint can leave a pending position. Bog stops on a source worker failure, and a pending checkpoint prevents automatic resumption: the line may already have been committed. Preserve the data directory and source, inspect the error and reconcile the source position against committed history before resuming. Blindly deleting or resetting a checkpoint can duplicate data or skip it. Likewise, investigate an unavailable journal anchor, truncation, malformed timestamp, invalid UTF-8, or an oversized line before restarting. For a missing checkpointed file, follow the rotation recovery steps above.

See [storage operations](storage-operations.md) for storage diagnostics and [ingest retries](../ingest-retries.md) for ambiguous append outcomes.
