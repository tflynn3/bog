# ADR 0063 — Packed checkpoints and typed projections

**Status** — Implemented for #215.

## Checkpoint blocks

Standalone and shared writable owners use the packed publisher. New v3
blocks encode repeated literal fragments in a segment-local template
dictionary. Each occurrence supplies numeric values in per-template
columns. The encoder keeps decimal widths where leading zeros are
significant and leaves overflows and unrecognized lines literal. The
timestamp and append ordinal remain independent of all line content.
New blocks with fewer than 16 rows use the raw format. The writer also
uses raw when a row exceeds the restart limit or packing would take at
least as many bytes.

Manifest versions, publication intent, authority selection, and pin drain
retain their existing contracts. A generation can reference v1 raw,
v2 dictionary, and v3 packed blocks. The checkpoint envelope reports the
equivalent raw size, and the manifest still binds both stored and decoded
sizes to the segment digest. Backup exports the original blocks and the
committed suffix. The offline backup reader independently validates and
decodes all three block versions. [Block format](../../internal/checkpoint/BLOCK_FORMAT.md) ·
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

`/checkpointz` reports packed rows in `packed_rows`. The existing
`dictionary_rows` field counts compressed rows across v2 and v3.
Decoded and stored bytes retain their existing segment-only meaning.

## Retained event projections

The compact `BOGPROJ1` sidecar is a derived file with a SHA-256 trailer.
Its header contains the source segment SHA-256, active projector identity,
event and posting counts, and the byte size of the large text table.
Chronological projection pages contain timestamp and ordinal deltas, the
raw block position, and the class-specific typed OCSF fields. Optional text
has a zero length. Large text values appear once in a segment-local table
and are referenced by ordinal. This bounds the storage cost of repeated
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

Template selection uses bounded counters and deterministic ordering. Decimal
columns and large-value references can encode recurring messages from many
sources without changing ingest parsing. Seekable restarts trade some space
for short reads. Derived projections trade disk space for exact typed scans
that can skip raw decoding. The publication trigger and eligibility remain
the owner's responsibility. Focused format tests use explicit cutoffs.
