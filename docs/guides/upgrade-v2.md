# Upgrade from v1.23.0 to v2.0.0

This procedure upgrades on the same Linux host with intake paused. It compares every committed row in a separate copy before accepting new traffic. Keep the stopped v1.23.0 data directory intact until the upgraded service has been checked. Use the v2.0.0 `bog` binary for both commands below.

1. Pause all producers and stop v1.23.0 cleanly. Wait for it to exit and release the directory lock. Keep intake paused throughout the copy and verification.
2. Copy the **entire** stopped data directory to a separate service-owned directory on a trusted local filesystem. Preserve the original as a rollback point. Make the copy with the service stopped; a live file-by-file copy is not a consistent snapshot. Ensure enough space for the copy, reference and temporary sorting files outside the data directory.
3. Export the stopped original to a regular file outside both data directories. Check the exit status before using the file; discard an incomplete export on failure.

   ```sh
   ./bog -data-dir /path/to/original -export-stopped > /path/to/reference.ndjson
   ```

4. Start v2.0.0 against the copy and compare it to that reference before the listener opens:

   ```sh
   ./bog -data-dir /path/to/copy -verify-upgrade-from /path/to/reference.ndjson -addr 127.0.0.1:8080
   ```

   On successful comparison, stdout includes `{"verified_rows":N}` and the server proceeds to bind the listener. This output alone does not prove the listener bound successfully; check process status and `/ready`. The comparison checks timestamp and line in order, including duplicates, and fails on missing, extra, malformed, or different rows. On a mismatch or recovery error the process exits without listening; investigate and retain the original and reference. Verification can prepare recovery state in the copy, so do not use the original for this step.
5. Check readiness and representative queries against the copy. Point the service configuration at the copy and resume intake only after checks succeed. Retain the original and reference according to your rollback policy. Once new writes are accepted on the copy, rolling back to the original alone would omit those writes.

`-export-stopped`, `-verify-upgrade-from`, and `-check-storage` are mutually exclusive. The export requires a stopped directory and emits ordered NDJSON on stdout; diagnostics go to stderr. Protect the reference as log data. Neither command supplies authentication: keep the server listener on a trusted network or behind an authenticated access layer. See [storage operations](storage-operations.md) for preflight and recovery diagnostics.
