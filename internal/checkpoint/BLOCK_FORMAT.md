# Checkpoint block format

Each immutable segment contains one nonempty block. Fixed-width fields are
little-endian. The 44-byte header is shared by all versions.

| Bytes | Field |
| --- | --- |
| 0–3 | Version u32 |
| 4–7 | Row count u32 |
| 8–11 | Encoded payload length u32 |
| 12–23 | Minimum timestamp, i64 Unix seconds and u32 nanoseconds |
| 24–35 | Maximum timestamp, same representation |
| 36–39 | CRC32C of the encoded payload |
| 40–43 | CRC32C of the preceding 40 header bytes |

Times are UTC instants spanning year 0001 through the nanosecond before
9999-12-31T23:59:59.999999999Z. The header records the exact inclusive extrema.
The encoded and reconstructed v1 representations are each bounded by 4 MiB
plus 68 bytes, including the header.

## Version 1, raw

Each row stores its timestamp (12 bytes), append ordinal (u64), UTF-8 line
length (u32), and the original line bytes. The legacy fixture writer emits
this version.

## Version 2, dictionary

The payload begins with the size of the equivalent v1 block (u32) and the
preset dictionary byte count (u16), followed by those dictionary bytes.
Bog samples up to 1,024 bytes from the first compact restart. The remainder
is a sequence of independently decodable raw DEFLATE streams that share the
preset dictionary. Each starts with three u16 fields in order:

1. Encoded stream length in bytes.
2. Compact stream length in bytes after inflation (at most 8,192).
3. Row count (at most 256).

Each stream expands to exactly the declared compact length and consumes
exactly the encoded stream length. The stream uses a fresh DEFLATE window
initialized from the block dictionary. Ordinal, seconds and nanoseconds
state starts at zero at every restart. Each compact row contains, in order:

1. Signed Go varint for the change in Unix seconds.
2. Signed Go varint for the change in nanoseconds. The reconstructed fraction
   is in [0, 1,000,000,000).
3. Unsigned varint for the XOR of the preceding and current append ordinals.
4. Unsigned varint for a timestamp reference, or zero for a literal line.
5. Unsigned varint for the byte count of the stored line, followed by the bytes.

A timestamp reference is the insertion byte offset plus one. Insert the row
instant formatted as a UTC timestamp with exactly three fractional digits
and a trailing `Z`, using its millisecond truncation for this text only.
The timestamp metadata retains full nanosecond precision. A writer replaces
only a byte-exact occurrence of that text. All other bytes are literal.

The writer selects v2 when each restart is smaller than its compact input
and the complete v2 block is smaller than v1. If any row cannot fit in one
restart or the size comparison fails, the writer emits v1. A v2 block's
rows contribute to the dictionary row count. A seek position is a raw row
offset in v1, or a restart offset and row index within that restart in v2.

## Version 3, packed

After the common header are the equivalent v1 block size (u32), the
encoded dictionary byte count (u16), and its decoded byte count (u16).
Both dictionary counts are zero when the block has no templates.
Otherwise the dictionary is a Zstd frame. The decoded dictionary starts
with an unsigned varint count of up to 4,096 large decimal values, each
stored as a u64. After that come up to 512 length-prefixed templates,
using at most 24 KiB in total. Template IDs begin at one. Byte 0xff in a
template marks a decimal value slot and precedes a flags byte. Bit 6
marks a large-value slot. The remaining bits are zero or an odd number
whose high bits specify a zero-padded decimal width from 2 through 20.
Everything outside the markers is literal UTF-8. A template has at most
32 slots.

The block then contains independent restarts with the same three u16
length and row-count fields as v2. A restart contains up to 32 KiB of
decoded columns and 2,048 rows. A payload shorter than the decoded size
is a Zstd frame. Equal sizes identify literal compact bytes. Zstd
windows are bounded to 64 KiB and decoded byte counts are checked before
use. All signed and unsigned variable-length integers use Go's varint
and uvarint encodings.

Each restart starts with a length-prefixed metadata column. In row order
it carries the changes in Unix seconds, the nanosecond fraction, and the
append ordinal as signed varints, then the template ID as an unsigned
varint. The initial state is zero. Ordinal changes wrap modulo 2^64.
Following the metadata are the count of template groups and each group's
template ID followed by its length-prefixed value columns. The restart
contains at most 512 value columns. Template zero has one column of
length-prefixed raw UTF-8 lines. Other templates have one numeric column
per slot, each starting at zero and storing signed deltas modulo 2^64.
A large-value column delta-decodes to a one-based reference into the
segment's numeric dictionary. Reference zero reads an additional
unsigned varint containing the literal value. In all cases reconstructing
the decimal value restores any zero padding indicated by the template.

Positions identify the encoded restart offset and the row to skip to
inside it. A live cursor owns its decoded columns and value state.
Concurrent scans use separate scratch. Walk checks every row and exact
column exhaustion before the block becomes a validated segment.

## Version 4, typed packed

V4 uses the common header, equivalent v1 size, dictionary lengths and
restart framing from v3. The dictionary contains up to 512 length-prefixed
templates totaling at most 24 KiB. Equal encoded and decoded lengths
identify literal dictionary bytes. A shorter payload is a Zstd frame.
Two zero lengths identify an empty dictionary.

Template IDs start at one. Each slot is an `ff` byte followed by a
type code. The following table describes the original text of a slot.

| Code | Text |
| --- | --- |
| 0 | Unsigned decimal in its shortest spelling |
| 2–20 | Unsigned decimal with at least one leading zero and exactly that width |
| 32 | Canonical dotted IPv4, stored as an unsigned 32-bit value in network byte order |
| 64–79 | Hexadecimal with `code - 63` digits, preserving leading zeros and letter case |

Template zero identifies literal lines. Literal fragments are UTF-8 and
may be empty. The writer splits long hex identifiers into adjacent
eight-digit slots when possible. Unsupported spellings can stay in template
fragments or in the literal lane. A v4 block keeps the 32-slot template,
512-lane, 32 KiB restart and 2,048-row bounds.

Restarts retain the v3 metadata and group layout. Literal rows still use
length-prefixed lines. Every typed lane starts with a predictor byte, a
width byte, and an unsigned varint base. The lower seven bits of the width
byte give the number of bits per residual, in [0, 64]. The high bit signals
a case stream and is valid for hex slots. Bits are packed least significant
bit first. Unused bits at the end of each stream must be zero. The lane
adds the base to each residual before applying the prediction.

| Predictor | Reconstruct the value from the rebased residual |
| --- | --- |
| 0 | Use the residual directly |
| 1 | Add the ZigZag-decoded delta to the prior value modulo 2^64. An unsigned varint after the base gives the first value and takes the place of its residual. |
| 2–33 | XOR with earlier slot `predictor - 2` in the same row |
| 34–65 | Add earlier slot `predictor - 34` in the same row modulo 2^64 |
| 66–97 | XOR with the high 32 bits of earlier slot `predictor - 66` |
| 98–129 | XOR with the low 32 bits of earlier slot `predictor - 98` |

A lane with case bits length-prefixes its residual stream and follows
it with a mask per value. Each mask has one bit per digit starting from
the rightmost digit. A set bit renders a hex letter uppercase. A digit
can never have its bit set. An omitted case stream renders lowercase.

Readers check typed value ranges, predictors, masks, bit padding and
exact column exhaustion. Each nonempty lane must serve at least one row.
Seek positions, metadata, pruning and query work use the v3 contracts.
The writer stages raw v1 when a packed restart cannot fit or the complete
packed block reaches the size of the equivalent raw block.

## Version 5, grouped typed packed

V5 uses the v4 prefix and restart framing with the same row, lane, decoded
byte, and window limits. Each dictionary template starts with an unsigned
varint group ID before its length and text. The ID is the one-based
template ID of either itself or an earlier group root. Aliases must match
the root's number and types of slots. Decimal padding widths may differ.
Rows select their exact template while reading value lanes from the root.
Each restart stores only one set of lanes per root.

Four length-prefixed metadata columns replace the single interleaved
column. They carry seconds, nanoseconds, and append ordinal deltas as signed
varints, then template IDs as unsigned varints. All lanes must be exhausted
at the end of the restart.

V5 also accepts sparse predictors 130–162 and repeating sparse predictors
163–195. In either range the first predictor uses no earlier slot and
requires a width of zero. The other predictors XOR the residual with the
low `width` bits of the earlier slot at index `predictor - first - 1`.
After the width byte, the lane stores the constant set bits and the varying
bit mask as unsigned varints. These masks must be disjoint. The varying
mask has at most eight runs of set bits. For a predictor using an earlier
slot, both masks must fit in the stated width. Each residual stores only
the bits named by the varying mask, in increasing bit order. Reconstruct
the residual by scattering those bits and ORing the constant set bits,
then apply the earlier-slot XOR if present.

Repeating sparse lanes place a length-prefixed bitmap after the two
masks. Bit zero of the first byte belongs to the first row and must be
clear. A set bit repeats the previous decoded value and consumes no
residual bits. Case masks still advance once per row. Both the bitmap
and residual stream have the same zero-padding and exact-exhaustion
rules as v4 lanes.

## Validation

Readers verify both CRCs, timestamp bounds, exact row and byte counts, UTF-8,
and decoded size. Segment consumers also validate the encoded size and
SHA-256 from the manifest, the reconstructed size for compressed formats, strict row order
by timestamp and append ordinal, and exact ordinal coverage across the
generation before exposing it.

## Version 6, shared archive templates

New standalone archives share one template table across their value pages.
The table is selected from the bounded archive before page encoding begins.
It uses v5's header, lane groups, and independent value pages. Each table
entry stores the lane group, an earlier template ID or zero, a shared-prefix
length for a nonzero reference, then the byte length and bytes of the
remaining suffix. All four integer fields use unsigned varints. Template
IDs start at one. A reference always points backward, and its prefix is
copied from the reconstructed template. Both the encoded table after
inflation and the total reconstructed template bytes are bounded to 24 KiB.
The complete reconstructed template obeys the same slot and UTF-8 rules
as v5.

A page has no dependencies on earlier pages. Reader positions still name
a page and the next row within it. The literal lane preserves lines with
no selected template. The writer falls back to v1 if a row cannot fit an
independent page or if the packed result would use as many bytes as v1.
A selector can name both v6 archives and older block versions, including
v5 standalone archives created by Bog 8.0. Backup exports those blocks
unchanged and the offline reader validates each version independently.
