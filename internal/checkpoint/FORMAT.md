# Offline checkpoint version 1

The legacy scanner reads `BOGWAL01` and `BOGCMT01` under the pinned directory
lock, checks every committed frame, and leaves both files untouched. Row ordinals
are zero-based append positions, including duplicates. Concurrent scans have
independent decode state. Close stops accepting operations and waits for active
operations and visitors to finish before releasing the lock. Visitors must
return before calling Close on the same handle.

A published `bog.checkpoint` is a JSON envelope containing a version 1 JSON
payload and the SHA-256 of its exact payload bytes. It records the SHA-256 of the
WAL bytes through the covered frame boundary, that boundary, the next append
ordinal, and up to 1024 immutable segment names, sizes, and SHA-256 digests. The
prefix digest binds this offline checkpoint to those bytes. The legacy fixture
publisher emits version 1 blocks with inclusive minimum and maximum timestamps
for range pruning. Rows within each block are sorted by timestamp then ordinal;
blocks may overlap. The reader merges them in that order.

Each segment is staged under an exclusive temporary name, set to mode 0600,
synced, and linked to its final name. Once the staging links are removed, the
directory is synced. The manifest is staged with the same mode, synced, renamed
over the authoritative name, and followed by a second directory sync. An error
from the rename attempt or final directory sync makes publication uncertain and
requires reopening. Old files and any unreferenced outputs from interrupted
publications are retained. The reader validates the authoritative manifest, WAL
prefix and committed frames, and every referenced segment. It syncs the directory
before exposing rows. Missing or corrupt referenced files fail closed. Uncovered
replay starts from the validated frame boundary and its next append ordinal.

The builder retains at most one decoded legacy frame, one bounded block of sorted row references,
and one encoded block, plus at most 1024 metadata entries. The reader retains at
most 1024 decoded blocks plus row/string overhead and one temporary block buffer;
manifest input is capped at 256 KiB. Ordinal validation also uses one bit per
row, bounded before allocation by the sum of declared segment payload sizes divided
by the minimum row size (at most 1024 times (MaxBlockSize - 44) / 24 bits).
These are fixed limits, but may be large.
Checkpoints exceeding the segment limit fail; external merge/compaction and live
recovery remain future work.

# Retained checkpoint version 2

A v2 generation uses the same envelope, immutable blocks, and
`covered_offset`, `next_ordinal`, and `segments` fields as v1. The
payload sets `version` to 2 and carries an `advance` object in place of
`source_sha256`. Segment entries can reference both versions of the
[block format](BLOCK_FORMAT.md). A dictionary segment adds `decoded_size`
to its entry. This is the byte length of the equivalent v1 block including
the header. Validation binds it to the dictionary block, and packing uses
it to bound reconstructed rows. Staging uses bounded restart scratch to
measure the encoded `size` and reserves that many bytes before allocating
or writing the complete block. Startup can also write dictionary blocks
to the v1 manifest while
converting an ordinary WAL. The legacy fixture publisher continues to emit
raw blocks.

The `advance` object contains the following fields.

| Field | Binding |
| --- | --- |
| `generation` | SHA-256 of the exact predecessor manifest payload |
| `covered_offset` | Predecessor's logical covered byte offset |
| `next_ordinal` | Predecessor's first uncovered append ordinal |
| `consumed_sha256` | SHA-256 of the exact whole frames consumed by this advance |

Digests in the JSON records are lowercase hexadecimal. The covered offset
and next ordinal strictly advance. Logical offsets always include the
original eight-byte WAL magic. The manifest digest covers the exact encoded
payload and gives the installed file its name,
`bog-checkpoint-<64 lowercase hex digits>`. A backup carries the same
envelope under `bog.checkpoint`. Verification of a selected generation
uses its own manifest and blocks. The predecessor and consumed frames can
be reclaimed after the corresponding pins drain.

## Owner handoff

`Publisher.PublishRecoveryView` borrows the caller's pin and consumes a
sequential reader starting at the predecessor's covered offset. The
publisher checks the entire bounded captured suffix, including the
uncovered remainder, before offering the successor to the selector. The
publisher uses the configured `ReplayTailBytes` ceiling for the captured
range and charges new output through `StagingBytes`. The owner continues
accounting for the captured backing data.

The new blocks and manifest are synced and installed under the existing
publication lock. The intent records the candidate manifest's identity
alongside the identities of new blocks. The selector callback receives
the generation and the captured committed bounds and suffix digest at
the new cutoff. The owner checks that the predecessor remains selected,
reconciles commits since capture under append synchronization, and
durably selects the manifest and matching writable tail together. The
owner keeps required files and pins through that decision. A selector
error leaves the attempt pending and requires recovery before dependent
operations resume.

`Publisher.RecoverRecoveryView` uses the owner's selected view under
the publication lock. The owner validates the durable selector and tail
identity, syncs the selected record and tail as needed, and supplies
their pinned readers. Checkpoint validates the selected manifest, segment
coverage, and committed suffix before syncing the directory and cleaning
up attempt-owned files. Only a durably selected generation can be activated
or supplied to new captures. The owner manages retirement of previously
selected generations and tails after their pins drain.

Release Verification can reproduce the two fixture cycles with
`go test ./internal/backup -run TestPinnedTailRecoveryTwoCycles` and
exercise both selection outcomes and interrupted cleanup with
`go test ./internal/checkpoint -run TestRecoveryViewInterruptedCleanup`.
The fixtures supply the owner-side selector and synced appends. See
[ADR 0035](../../docs/adr/0035-tail-only-retained-recovery-contract.md)
for the composed runtime acceptance criteria.

# Standalone archive selector version 3

An archive seals one contiguous append-ordinal interval in an immutable
packed block. The block is ordered by timestamp and append ordinal, so
timestamps can overlap across archives. An archive's segment basename is
its stable ID. Live advances keep the selected prefix and append new
archives. A database upgraded from v1 or v2 keeps its legacy segment list
as the selector's initial prefix, with its original ordinal coverage.

The selector starts with the 120-byte header below. All integers are
little-endian. Covered offsets include the eight-byte WAL magic.

| Byte range | Field |
| --- | --- |
| `[0,8)` | ASCII `BOGARC03` |
| `[8,40)` | Predecessor generation digest |
| `[40,56)` | Predecessor covered offset and next ordinal, each 64 bits |
| `[56,72)` | Selected covered offset and next ordinal, each 64 bits |
| `[72,104)` | Digest of consumed WAL frames |
| `[104,112)` | Total and legacy entry counts, each 32 bits |
| `[112,120)` | Row count covered by the legacy prefix |

Each page stores up to 64 consecutive 64-byte entries, then the SHA-256
of those entries. Each entry stores the segment name's 16-byte binary
suffix, the 32-byte segment digest, and four 32-bit values for stored
size, decoded size, archive row count, and reserved zero. Legacy entries
have archive row count zero. An archive starts at the previous archive's
end ordinal or at the legacy row count. The selector ends with the
SHA-256 of the header and all pages, including page digests. That last
digest serves as the generation ID. The selector allows at most 65,536
entries. Each attempt still stages at most 1,024 new blocks.

Selection follows the retained checkpoint publication protocol. The owner
syncs each new block and the selector before durably selecting the pair
of selector and committed suffix. Raw gram summaries and typed event
sidecars bind to the verified segment and can be rebuilt from its original
data. The raw summary can only rule out a possible match. Readers verify
positive candidates against exact raw bytes or exact typed fields.
