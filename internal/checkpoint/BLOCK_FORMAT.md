# Checkpoint block format

Each immutable segment contains one nonempty block. Fixed-width fields are
little-endian. The 44-byte header is shared by both versions.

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

## Validation

Readers verify both CRCs, timestamp bounds, exact row and byte counts, UTF-8,
and decoded size. Segment consumers also validate the encoded size and
SHA-256 from the manifest, the reconstructed size for v2, strict row order
by timestamp and append ordinal, and exact ordinal coverage across the
generation before exposing it.
