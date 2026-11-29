# Disk-backed checkpoint history

The live WAL and command integration uses the [reservation contract](LIMITS.md).

`Catalog.Replace` opens the authoritative `bog.checkpoint` in a pinned
directory. A shared advisory lock on `bog.checkpoint.lock` serializes
replacement with publication and reclamation. A competing exclusive operation
returns `EWOULDBLOCK`. An unfinished attempt in `.bog-checkpoint-stage`
requires reopening the legacy checkpoint and calling `OpenPublished` or
retrying `Publish`. The publisher validates and syncs the authoritative
namespace before removing any unreachable files whose ownership it recorded.
Keep the coordination file in place while the directory is in use. History uses the manifest and block formats in
[checkpoint/FORMAT.md](../checkpoint/FORMAT.md) and
[checkpoint/BLOCK_FORMAT.md](../checkpoint/BLOCK_FORMAT.md).

The reader verifies the exact manifest payload hash, every referenced file's
size and SHA-256, the block version and both CRC32C checksums, row boundaries,
decoded sizes, UTF-8, exact inclusive time bounds, and strict order by UTC instant and append
ordinal. Across the segment set it checks that every ordinal in
`[0, NextOrdinal)` occurs once. Validation takes place before the catalog makes
a generation available. Unreferenced files have no effect. After activation,
segments must remain immutable and available while any generation refers to
them. An I/O error terminates the scan. A caller building a query page should
publish it only after its scan succeeds.

## WAL boundary and backup

`Generation.ID` is the SHA-256 of the exact manifest payload. `Boundary` carries
the separate SHA-256 of the WAL bytes in `[0, CoveredOffset)`, including the
eight-byte `BOGWAL01` magic, and the first append ordinal after that prefix.
The prefix digest identifies the bytes covered by the checkpoint. In v1 it
does not uniquely identify a WAL file or provide a writer epoch.

Checkpoint publication binds that offset to the end of a complete legacy
frame under the directory lock, or to byte 8 for an empty checkpoint. The
history reader consumes the published boundary with the validated segment
set. Recovery or backup must independently establish the matching WAL identity,
verify the committed frame boundaries and fix a committed end before replay
or export. The uncovered interval is `[CoveredOffset, committedEnd)`. Start
that suffix at `NextOrdinal` and retain complete frames in append order.
Generation acquisition pins the segment snapshot for this procedure. It does
not capture the committed end of a live WAL.

The interoperability fixture in `TestPublisherCompatibilityAndWALOracle`
uses the existing WAL writer and v1 checkpoint publisher, with a maximum-size
frame, duplicate rows, backfill, timestamp extrema and an uncommitted suffix.

## Query and lifetime

Acquire captures one generation. A reader can scan it after a swap, including
when its first scan begins after the swap. A request for an ID other than the
current ID returns `*ExpiredError`. Readers and in-flight scans hold separate
references. `Generation.Drained` closes once the generation has been retired
and all of those references are gone. A generation normally holds a directory
descriptor and a shared lock on a record listing the segments it protects.

For a validated startup generation, a clean ENOSPC during pin registration
allows `Catalog.InstallStartup` to retain the exclusive publication lock as
the generation's pin. Publication and reclamation wait while this lock is
held. `Catalog.PromoteStartupPin` registers a regular pin under the same lock
before releasing it. If shutdown intervenes, the final generation reference
releases the lock.

Call `Catalog.Reclaim(ctx, dir)` to reclaim segments observed by that
catalog in retired generations. It validates the current on-disk checkpoint
under the exclusive publication lock, checks the recorded file identity, and
requires an exclusive segment lock before unlinking. Shared segments and
segments pinned by any participating catalog, including another process,
remain eligible for later calls. Reclamation preserves unknown files and can
be retried after `Catalog.Close`. Use the same locking protocol for all
publishers and readers of a directory where reclamation is enabled.

The merge uses at most one cursor per overlapping segment. Its heap key is
`(timestamp, append ordinal)`, preserving duplicate lines and backfill.
A query skips disjoint segment time bounds and binary-searches the sparse
points in each candidate. The interval is half-open, the optional continuation
position is exclusive, and matching uses the exact case-sensitive substring.
Serving validation builds in-memory four-byte gram filters from verified
decoded lines in larger segments. A search with at least four literal bytes
can jump over a range with missing grams using its verified block position.
Dictionary ranges begin at restart boundaries. Possible matches and shorter
literals use exact matching. Probe preparation, range seeks, decisions, and
jumps all consume query work. The caller owns cursor authentication and the
lifetime of output it retains.

## Memory bounds

Let `S ≤ 1024` be the number of segments in a generation and
`B ≤ checkpoint.MaxBlockSize` the largest segment's encoded size.

- The manifest input is capped at 256 KiB. Each generation retains file
  metadata, at most 128 sparse seek points per segment, and at most 1 KiB of
  preset dictionary per dictionary segment. The serving generation also
  retains at most 1,024 search ranges, each with a 4 KiB filter and start
  position. Each replacement validates one candidate at a time with one encoded buffer of at most `B` bytes and one
  bounded restart. The fast path uses a reusable bitmap sized by the largest
  block's validated row count to prove dense ordinal ranges.
- For blocks with shuffled ordinal membership across runs, exact
  coverage validation uses an additional bitmap of at most 2 MiB. It revisits
  sparse runs that intersect each ordinal window. Ordinary legacy conversion
  produces contiguous ordinal intervals, even with timestamp backfill, so it
  takes the fast path and reads each segment once.
- Each scan holds a heap and cursor metadata of size `O(S)`, at most one 4 KiB
  page per overlapping run, and one reusable line buffer up to the maximum
  decoded line length of 4 MiB. A scan shares up to 768 bytes of literal
  probes across all cursors within the fixed scan reservation. Each dictionary
  cursor holds at most one
  8 KiB restart. Cursors in a scan share the inflater and encoded restart
  scratch. Query admission includes each dictionary cursor's decoded
  reservation, and the work meter charges both encoded and compact bytes
  before inflating a restart. A matched line passed to the visitor is a
  separate copy. Page reads open one segment at a time relative to the pinned
  directory. Simultaneous scans each have their own bounded working state.
- Total retained metadata includes each still-pinned generation. Legacy
  conversion and WAL-tail replay remain separate operations. Their existing
  frame scanner holds at most one `store.MaxBatch` payload and its decoded
  rows. A caller combining the operations must add its tail indexing and
  query output buffers to the memory budget.
