# ADR 0065 — Immutable object placement for sealed runs

**Status** — Implemented for standalone serving in bog/8.4/O1.

## Identity and publication

The selected checkpoint manifest continues to identify the recovery boundary,
ordinal extents and whole-object digests. The standalone owner can place v3
sealed runs with an inclusive maximum timestamp strictly earlier than the
`POST /archive/offload?before=` cutoff in a customer-owned path-style S3
bucket. The running process gets its endpoint and prefix from `-archive-url`,
its keys and optional session token from the AWS environment, and its
signing region from `AWS_REGION` or `AWS_DEFAULT_REGION` (default
`us-east-1`). Legacy blocks and the writable WAL stay local.

The object key is the lowercase SHA-256 of the exact encoded block below the
configured prefix. Bog sends a conditional PUT with `If-None-Match: *` and
uses no object deletion. It verifies the object by reading every aligned range,
checking its full extent and local digest. This verification also settles
precondition failures and ambiguous PUT results. A failed verification leaves
the selected placement unchanged. An uploaded object can be present after a
crash before local publication. The next attempt converges on the same key.

One checksummed local placement file binds the bucket and prefix, the
manifest run identity, the block layout, exact time bounds, sparse seeks, and
SHA-256 for each aligned range. Bog stages and syncs the replacement file,
renames it, then syncs the owned directory before selecting new placements
or reclaiming local files. The archive receipt counts rows installed in that
transaction and total archived rows after installation. A retry of an already
installed cutoff reports zero new rows. Checkpoint advancement continues to
include remote runs in its verified ordinal coverage. Recovery verifies local
placement metadata against the checkpoint before serving and does not fetch
remote bodies.

## Capture and query contract

A catalog capture fixes the source of each run for its entire lifetime. A
local capture keeps its local files and derived indexes through the existing
generation pin protocol. Once selected, remote placement supplies new
captures while old local captures drain. Reclamation checks live pin records
and observed inode identity under the publication lock before unlinking.
On restart, verified local copies left after placement publication are also
eligible for pin-aware cleanup. Network requests run outside ingest, capture
and publication locks.

Raw and projected readers share the same encoded-block reader and reconstruct
the original line bytes. A remote source only reads an aligned range up to
256 KiB. It requires HTTP 206, correct interval and total object size, and
an exact SHA-256 match before supplying bytes to a decoder. Reuse of verified
ranges is request-scoped. Time bounds can eliminate a run without a remote
read. OCSF falls back to projecting verified originals using the captured
mapping. Page and event responses stage results before delivery, and any
missing, malformed or corrupt required range returns HTTP 503 with
`archive unavailable\n` and no cursor. Live replay uses its pinned placement
when a replay gap extends into checkpoint history.

The live backup consumer exports the exact captured encoded blocks, including
remote blocks, into a self-contained image. A stopped consumer that has no
object store configuration refuses a directory with durable archive placement.
Pattern discovery in archive-enabled standalone serving begins on demand,
so an idle restart does not prefetch archived blocks.

Later raw and OCSF indexes may avoid remote reads using verified bounds or
authenticated metadata. An index is derived state and must be bound to the
captured block identity and, for projections, the mapping identity. Local
indexes and cached results cannot substitute for verification of required
remote ranges in a new capture.
