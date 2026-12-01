# Packed checkpoints and event projections

Bog automatically uses packed checkpoints for eligible retained history in standalone and shared installations. Since v7.1.0, repeated message fragments can be stored as templates with changing IPv4, decimal, and case-preserving hexadecimal values in typed columns. Timestamps, append order, and exact raw lines remain available to raw search, event results, exports, and backups. No configuration flag or manual conversion is required.

Packing is opportunistic: blocks with fewer than 16 rows, rows beyond the restart limit, and blocks that would not save space use the raw format. Unrecognized lines and numeric overflows remain literal. A generation can contain raw, older dictionary, v3 decimal packed, and v4 typed packed blocks, so compression depends on the workload and is not guaranteed for every block.

## Capacity expectations

Compression depends on the lines, block composition, and filesystem allocation. The v7.1.0 Loghub developer test sets a 3,500,000-byte limit for the entire allocated database, including indexes, and requires less than half the v7.0.0 allocation for the same fixture. This is a fixture-specific target, not a sizing guarantee. The [packed checkpoint decision](../adr/0063-packed-checkpoints-and-typed-projections.md) records a separate generated-fixture comparison and its measurement method.

## Inspect checkpoint storage

On a standalone listener, request the checkpoint status:

```sh
curl http://127.0.0.1:8080/checkpointz
```

| JSON field | Meaning |
| --- | --- |
| `rows` | Rows in the checkpoint. |
| `packed_rows` | Rows stored in packed v3 and v4 blocks. |
| `dictionary_rows` | Compressed rows across dictionary v2 and packed v3 and v4 blocks; includes `packed_rows`. |
| `decoded_bytes` | Equivalent decoded segment bytes. |
| `stored_bytes` | Stored segment bytes. |
| `uncompressed_bytes` | Alias of `decoded_bytes`. |

These byte counters describe segments, not the entire database, WAL, indexes, or backup. Compare them to understand checkpoint compression, but provision disk space for the complete installation and ongoing maintenance. The browser status also shows checkpoint compression. For shared project status and authorization, see [shared mode](shared-mode.md).

## Recovery and event search

Packed blocks retain the existing durable publication and generation pinning rules. Backups contain the original checkpoint blocks and committed WAL suffix; the backup reader validates and decodes raw, dictionary, and packed blocks. Keep the complete data directory and follow the [backup and restore guide](backup-restore.md) rather than copying individual active files.

OCSF projections and indexes are derived from verified history and the active mapping. Bog validates them at startup and rebuilds missing or stale derived files when needed; backups do not include these sidecars. Typed projections allow event scans to examine mapped fields before reading selected raw lines. Raw search continues to use the original lines, including lines that do not map to events. See [OCSF mappings](ocsf-mappings.md) and [storage operations](storage-operations.md) for mapping and recovery procedures.
