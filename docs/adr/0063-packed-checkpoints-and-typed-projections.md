# ADR 0063 — Packed checkpoints and typed projections

**Status** — Implemented for #215 and extended for #225.

## Checkpoint blocks

Standalone and shared writable owners use the packed publisher. New v4
blocks store typed IPv4, decimal, and case-preserving hex values in
per-template columns. Each column has a frame of reference and can exploit
repeated values, previous-value deltas, and values shared with earlier
slots. Exact padding and case remain part of the input data. Other text
remains in template fragments or literal rows. Timestamp and append ordinal
remain independent of line content. The writer uses v1 raw for blocks
with fewer than 16 rows, rows that cannot fit a restart, or when the
packed block would reach the size of v1. The normal v4 publication target
is 2 MiB of decoded payload to reduce the working set of the writer and
index builder. Oversized rows and capacity-driven merging can use the
full block limit.

Manifest versions, publication intent, authority selection, and pin drain
retain their existing contracts. A generation can reference v1 raw,
v2 dictionary, v3 decimal packed, and v4 typed packed blocks. The
checkpoint envelope reports the equivalent raw size. The manifest binds
the stored and decoded sizes to the segment digest. Backup exports the
original blocks and the committed suffix. The offline backup reader
independently validates and decodes all four block versions.
[Block format](../../internal/checkpoint/BLOCK_FORMAT.md) ·
[Independent recovery-view consumers](0037-independent-recovery-view-consumers.md)

The Zstd codec is pinned to `github.com/klauspost/compress` v1.20.5.
The vendored source also contains upstream's `go.mod` so the local
replacement supplies the same codec to offline `-mod=readonly` builds.
To refresh the codec, generate a new vendor tree in a staging directory
using a temporary module file with the upstream version and no local
replacement. Copy upstream's `go.mod` into the matching vendored directory
and record the local replacement in both the root `go.mod` and
`vendor/modules.txt`.

A block position belongs to a verified immutable source and identifies a raw
row offset or a restart offset and row index. The position before advancing
names the row that advance will return. Advance yields exact time, append
ordinal, and line size. The caller may then reconstruct the line into a
buffer of that size until the cursor advances. Packed restarts cap decoded
columns at 32 KiB and 2,048 rows. Each cursor keeps its own bounded column
state. Serial cursor advances can share one bounded codec and encoded buffer.
Packed restart work includes compact bytes in groups of sixteen and skipped
rows. Consumers charge raw candidate bytes separately. Larger packed
restarts can contain several search ranges, so interior seek positions
preserve the granularity of literal pruning.

After a successful `Next`, `BlockCursor.PackedFields` exposes a read-only
view on a v4 templated row. `Literal(i)` yields immutable text and `Slot(i)`
yields a typed value by copy. A template with `n` slots has `n+1` literal
fragments, including empty fragments at either boundary or between adjacent
slots. Values carry the exact decimal or hex width, hex case mask, or
IPv4 value in network byte order. `PackedField.AppendText` restores a slot's
original spelling. The view is borrowed until the next call to `Next` on
that cursor, including a call that returns an error. Callers use `ReadLine`
for literal rows and for v1 through v3.

`/checkpointz` reports v3 and v4 rows in `packed_rows`. The existing
`dictionary_rows` field counts compressed rows across v2 through v4.
Decoded and stored bytes retain their existing segment-only meaning.

## Retained event projections

The compact `BOGPROJ1` sidecar is a derived file with a SHA-256 trailer.
Its header contains the source segment SHA-256, active projector identity,
event and posting counts, and the byte size of the large text table.
Chronological projection pages contain timestamp and ordinal deltas, the
raw block position, and the class-specific typed OCSF fields. Optional text
has a zero length. A source IP can use text or the reserved zero text ID
followed by four network-order bytes for a canonical IPv4 address. This
extension preserves the previous text representation. Sidecar readers
that predate it rebuild sidecars containing the reserved value. Large text
values appear once in a segment-local table and are referenced by ordinal. This bounds the storage cost of repeated
mapping literals independently of the number of rows that use them.
Projection pages and legacy posting-reference pages have bounded decoded
lengths and use independent Zstd frames when compressed.

Compact posting references store the legacy key and chronological
projection index. The existing `EventRuns` adapter synthesizes time,
ordinal, and raw location from the projection pages. Small legacy
segments keep their fixed-width posting file and use a projection-only
companion. Empty projections need no files. New files are staged, synced,
renamed, and directory-synced. Startup checks the format, digest, projector
identity, and structural bounds and rebuilds derived files from verified
blocks when needed. Mapping updates use the existing private mapping cache
and raw generation pin. Obsolete sidecars follow segment reclamation and
mapping pin drain. Backups exclude these derived files.
[OCSF projection](0058-ocsf-event-projection.md) ·
[Generation pins](0002-bounded-history-generation-pins.md)

`Reader.ScanProjectedEvents(ctx, start, end, filter, work, visit)` is the
retained interface for #214. It applies all typed predicates exactly over
`[start,end)` and visits matches in timestamp and append ordinal order.
It yields typed values and an opaque position that callers may pass to
`ReadProjectedLine` within the same captured generation. The scan reads
only sidecars. Callers can count events or select result rows before reading
raw lines. The scan owns the generation and mapping references through
visitor return. It uses one shared page buffer and decoder, bounded
per-segment positions, and scratch for one projection's values.
`ProjectedScanBytes` provides its admission bound. The work meter charges
page decoding, field examination, and ordered merge operations. Visitors
may retain output and can stop by returning an error.

## Trade-offs

Template selection uses bounded counters and deterministic ordering.
V4 uses one lower-memory Zstd encoder for the publication attempt.
Typed prediction makes the compression less dependent on Zstd matching
over repeated textual digits. Seekable restarts trade some space
for short reads. Derived projections trade disk space for exact typed scans
that can skip raw decoding. The publication trigger and eligibility remain
the owner's responsibility. Focused format tests use explicit cutoffs.

## Linux developer check

Run the 200,000-row developer fixture and the v3-to-v4 restart test with
v7.0.0 built from `9b0c5c3ec9c0cc758373f637cb6a12e7af6d3bff` on the same
Linux runner and filesystem.

```sh
bog-linux run -- bash -c 'set -euo pipefail
baseline_dir=$(mktemp -d)
cleanup() { rm -rf -- "$baseline_dir"; }
trap cleanup EXIT
git archive 9b0c5c3ec9c0cc758373f637cb6a12e7af6d3bff | tar -x -C "$baseline_dir"
(cd "$baseline_dir"; GOPROXY=off go build -o "$baseline_dir/bog-v7" ./cmd/bog)
GOPROXY=off BOG_PACKED_BUDGET_CHECK=1 BOG_PACKED_BASELINE="$baseline_dir/bog-v7" \
  go test ./cmd/bog -run "^TestPackedCheckpoint(AllocatedBudget|V3Upgrade)$" -count=1 -v'
```

The test sums Linux `st_blocks × 512` by file class after WAL retirement.
It measures the server's `VmHWM` before and after abrupt restart and
verifies paged raw results and two SSH projections against the append
model. The developer fixture uses generated log lines at the published
scale and timestamp distribution.

| Allocated bytes | v7.0.0 | v4 |
| --- | ---: | ---: |
| Segments | 5,128,192 | 2,019,328 |
| OCSF sidecars | 1,249,280 | 819,200 |
| Manifest | 4,096 | 4,096 |
| WAL | 0 | 0 |
| Directories and other files | 16,384 | 16,384 |
| Total | 6,397,952 | 2,859,008 |

The v4 process peaked at 52,328 KiB before abrupt restart and 37,220 KiB
after restart and the full paged walk.
