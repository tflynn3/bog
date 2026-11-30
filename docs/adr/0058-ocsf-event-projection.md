# ADR 0058 — OCSF event projection

**Status** — Implemented for #182. This is the shared projection and
filtering contract for the SSH and HTTP additions in #183.

`internal/ingest.ProjectEvent` projects a committed raw log line into a
typed OCSF event. The WAL frame index, retained segment index, and
command-owned event scan use the same mapper. The ingest timestamp and
global append ordinal determine event order. Each NDJSON result carries
the ingest timestamp, original line, and projected event. Raw queries
continue to search all committed lines, including malformed audit records.

| Linux audit type | Class UID | Activity ID | Class fields |
| --- | --- | --- | --- |
| `USER_CMD` | Process Activity (1007) | Launch (1) | `process.cmd_line` from quoted text or hexadecimal bytes decoded as UTF-8 |
| `ADD_USER` | Account Change (3001) | Create (1) | `user.uid` from `id` and `user.name` from `acct`, as available |
| `DEL_USER` | Account Change (3001) | Delete (6) | `user.uid` from `id` and `user.name` from `acct`, as available |

For these types, `auid` is the audit actor's `actor.user.uid`. UIDs
are strings. The audit outcome `res=success` maps to `status_id=1`,
and `res=failed` or `res=failure` maps to `status_id=2`. When
present and valid, `addr` supplies `src_endpoint.ip`. Missing optional
values and their empty parent objects are omitted. Process Activity
requires a valid, nonempty command.

`GET /events` takes one class per request. Audit predicates exactly match
`activity_id`, `actor.user.uid`, `status_id`, and the selected
class's command or target account fields. The optional
`src_endpoint.ip` predicate applies to all classes. A supplied IP must
be a single bare IPv4 or IPv6 address. Parsing uses `net/netip` and
compares the canonical spelling. Empty, repeated, CIDR, malformed, and
zone-qualified values receive HTTP 400. Events without an address fail a
supplied IP predicate. The browser submits applicable class fields and
displays the projected values and raw line as text.

SSH and HTTP keep their existing key combinations. Audit rows contribute
one posting keyed by class. After merging postings in ingest timestamp
and append order, the scan loads each candidate in the same pinned
capture and applies every exact predicate before counting a match.
Candidate reads, mapping, and response preparation remain subject to
the existing query work and byte limits.
[Retained query limits](0055-retained-query-resource-construction.md)

The retained sidecar header contains the ingest posting version, audit
projection revision, and segment digest, in that order. A change in
audit mapping or key membership must advance the audit revision. Advance
the ingest posting version when the posting format changes or when an
SSH or HTTP mapping change affects which rows or keys enter the index.
A missing or mismatched sidecar follows the existing rebuild path over
verified segments. The WAL derives its postings again from the committed
prefix on restart. Rebuilding reads the existing manifest, segment, and
WAL formats.
