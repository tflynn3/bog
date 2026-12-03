# Backup bundle version 1

The recovery point identifies one v1 checkpoint manifest by the SHA-256 of
its exact JSON payload and a committed end in one pinned legacy WAL. Offsets
are absolute from the start of that WAL, including the eight-byte
`BOGWAL01` magic. Export checks every covered frame, the next ordinal at
the covered boundary, and the covered prefix digest from the manifest. The
caller must capture the manifest identity, boundary and committed end together
and keep the readers valid until export returns. The v1 WAL prefix digest
identifies the covered bytes. It is not a writer epoch.

The bundle is a directory with exactly these regular files.

| Name | Contents |
| --- | --- |
| `bog.backup` | Fixed 128-byte bundle metadata |
| `bog.checkpoint` | Original [v1 checkpoint manifest envelope](../checkpoint/FORMAT.md) |
| Each segment named in the manifest | Original [raw, dictionary, or packed checkpoint block](../checkpoint/BLOCK_FORMAT.md) |
| `bog.wal.tail` | Exact legacy frames in `[CoveredOffset, CommittedEnd)`, starting at file offset zero |

The metadata layout is fixed. Integers are unsigned little-endian on disk.
Both offsets must fit in signed 64-bit positions.

| Byte range | Field |
| --- | --- |
| `[0,8)` | ASCII `BOGBAK01` (format version 1) |
| `[8,40)` | Manifest payload SHA-256 |
| `[40,48)` | Checkpoint covered offset |
| `[48,56)` | Checkpoint next append ordinal |
| `[56,64)` | Captured committed end |
| `[64,96)` | Tail SHA-256, including SHA-256 of the empty string for an empty tail |
| `[96,128)` | SHA-256 of the preceding 96 metadata bytes |

A tail frame contains a 16-byte header (payload size, its bitwise complement,
payload CRC32C, CRC32C of the first 12 header bytes) followed by one legacy
ingest payload. Verification checks the exact tail size and digest, complete
frames, frame checksums and ingest decoding. It checks every segment's size,
SHA-256, block CRC32Cs, timestamp bounds and row order, plus exact coverage of
`[0, NextOrdinal)` across all segments. The manifest carries the digest of
the omitted covered prefix. That digest is checked against the source WAL
during export. Bundle checksums detect corruption and do not authenticate a
bundle from an untrusted source.

## Recovery and publication

Export and restore use the same layout. A restore is self-contained and can
be opened with `OpenRestored`. This is an engine image whose tail requires
checkpoint-aware replay. Starting the legacy WAL writer on the image is not
supported.

The destination parent must exist on a trusted local filesystem that supports
advisory locks, atomic rename, and directory sync. Export and Restore share an
exclusive publication protocol scoped to the opened parent and exact
destination basename. The caller controls the pathname against other
filesystem writers. A waiting retry honors context cancellation.

New staging entries are private siblings in the reserved `.bog-backup-v1-`
namespace. The persistent `.bog-backup-v1-lock` file coordinates publishers
in the same parent and allows the WAL owner to hold its directory lock
concurrently. A retry reclaims an abandoned copy only after validating its
claim and directory identity and acquiring the stage directory's lock.
Prefix-only entries from older releases and entries for other destinations
are preserved. The lock file and staging metadata live outside the v1 image.

Export and Restore sync the staged files and directory before publication.
Restore also verifies the staged copy. On Linux one directory-relative rename
installs the image over an absent destination or an empty placeholder, and
the publisher syncs the parent before returning success. A populated
destination is preserved. An uncertain rename or a sync failure after rename
returns `ErrPublicationUncertain`. Reopen and verify the destination before
retrying. A later attempt can clean up abandoned staging metadata beside a
completed image without modifying the image.
[ADR 0009](../../docs/adr/0009-backup-staging-recovery.md)

## Working memory

Let `S ≤ 1024` be the number of segments and `B ≤ 4 MiB + 68 bytes` the
largest encoded block. Verification, export and restore each use at most
one encoded block buffer, bounded by `B`, and one bounded compressed restart.
Ordinal coverage uses one bit per covered row, with an upper bound derived
from the declared v1-equivalent sizes (at most about 21.34 MiB). This bound holds even for shuffled ordinal membership
across segments. Manifest input is capped at 256 KiB with `O(S)` parsed
metadata. Copying uses one streaming buffer. WAL validation and replay use
one payload buffer up to 4 MiB and the decoding state and rows of one frame.
These operations retain no full checkpoint or WAL history in memory.

The restored query reader retains the segment metadata and sparse time bounds.
Each page holds at most one 4 KiB buffer and one cursor per overlapping run,
with a heap for their ordered merge and one transient checkpoint line up to
the block limit. A v2 cursor adds an 8 KiB restart buffer. A v3, v4, or v5 cursor
adds up to 32 KiB of decoded columns, bounded column state, and a
reconstructed row. The page shares codec and encoded-restart scratch
across cursors. It scans the bounded WAL suffix once per page and keeps at
most `limit + 1` matching tail keys and frame locations in a heap. The merge
rereads frames only for tail rows that enter the result, caching the most
recently decoded frame. Both passes use bounded single-frame decoding. The
result holds at most `limit` row bodies, and tail lookahead uses the matching
key alone. The tail scan and cursor walk repeat for each continuation.
Whole-frame replay can also be used independently of queries.

# Backup bundle version 2

`ExportRecoveryView` consumes a caller-pinned recovery view and publishes
the same directory layout using v2 metadata. The bundle carries the exact
captured manifest envelope, which can encode either a v1 or a v2
generation. The tail file is still the exact suffix at physical offset
zero. The exporter checks the declared suffix byte ceiling before opening
readers and verifies that the suffix ends at the captured byte and ordinal
bounds.

| Byte range | Field |
| --- | --- |
| `[0,8)` | ASCII `BOGBAK02` |
| `[8,40)` | Manifest payload SHA-256 |
| `[40,48)` | Checkpoint covered logical offset |
| `[48,56)` | Checkpoint next append ordinal |
| `[56,64)` | Committed logical end |
| `[64,72)` | Committed first free ordinal |
| `[72,104)` | SHA-256 of the entire bundled suffix |
| `[104,136)` | SHA-256 of the preceding 104 metadata bytes |

The integer encoding and logical coordinates are unchanged from v1.
Verification matches the manifest boundary and digest to metadata and
checks the committed ordinal against frame replay. An empty suffix has
equal covered and committed bounds and the SHA-256 of the empty string.
The bundle carries no writable tail identity or epoch.

Verify, Restore, and the offline query readers accept both versions.
`VerifyPinnedRecovery` returns the complete point and a verified logical
offset reader for either version. For v1 it derives the committed ordinal
by replay. Its admission hook runs before any suffix reads. Both versions
share the destination-scoped staging protocol and its recovery semantics.

# Shared installation bundle version 1

A shared bundle uses a private directory containing `bog.shared-backup`,
`projects.json`, `mappings-<project>.json` for each configured mapping,
and one v2 image directory named `image-<volume index>-<project>` for
each project and volume. Volume zero is the original or only data
directory. Volume one, when present, serves new appends. Each image
uses its own local ordinals. The original image's committed ordinal
is the offset for the additional image's ordinals when serving a pair.

The manifest is canonical compact JSON with an ordered volume list and a
project list sorted by ID. It records each source volume's canonical path,
filesystem ID and directory inode, the SHA-256 digest of the private
startup configuration and each exact startup mapping, and a v2 receipt
for every image. Verification checks each image against that receipt,
including its committed cutoff, manifest identity and WAL suffix.
The manifest's row count is the checked sum of the child counts. Its
SHA-256 is the installation recovery point. Checksums detect corruption
under the same trusted-filesystem assumptions as v1 and v2.

The shared server pins every committed boundary under one append barrier
and releases the barrier before copying and validating images. The
destination-scoped publisher installs the complete bundle as a unit.
Shared restore uses one caller-specified root per volume. The command
locks both roots and binds an interrupted attempt to the bundle receipt
and replacement directory identities. It reserves both destinations
before copying, stages and syncs each member on its destination
filesystem, installs the images and private settings,
and registers paired roots with the replacement directory identities.
Startup stays fenced until the primary restore marker is removed after
both roots are synced. A retry with the same bundle and destinations
can finish a marked restore. A completed restore occupies its destinations.

A v2 bundle can carry a [version 3 standalone archive selector](../checkpoint/FORMAT.md)
as `bog.checkpoint`. The bundle copies the exact selector and every block
it references, including any legacy prefix. Verification checks each
archive's contiguous ordinal range in addition to the whole checkpoint
boundary. Derived search indexes are rebuilt or loaded by the serving
catalog after restore.

A standalone archive may use a version 6 shared-template checkpoint
block. The reference walk reconstructs the archive's template table
before decoding its independent value pages. It accepts version 6 and
earlier blocks in the same selector. Raw search summaries and typed
projection caches are derived from verified blocks and remain outside
the backup bundle.
