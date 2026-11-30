# ADR 0058 — OCSF event projection

**Status** — Implemented for #182 and extended for local mappings in
#191. The contract covers Linux audit, SSH, and HTTP event projection
and filtering.

`internal/ingest.ProjectEvent` projects a committed raw log line into a
typed built-in OCSF event. Its validators are the first stage of the
shared ingest projector. The ingest timestamp and global append ordinal
determine event order. Each NDJSON result carries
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

## Local mappings

Set `-ocsf-mappings=rules.json` to load an ordered array of rules when
Bog starts. Each rule supplies a `class_uid`, a Go regular expression
as `pattern`, and a `fields` object keyed by the dotted OCSF field
names. The expression uses Go's leftmost-first matching. Use anchors
when the rule should match the entire line.

```json
{
  "mappings": [
    {
      "class_uid": 3002,
      "pattern": "^login user=(?P<user>[^ ]+) ip=(?P<ip>[^ ]+)$",
      "fields": {
        "user.name": "${user}",
        "src_endpoint.ip": "${ip}",
        "status_id": 1
      }
    }
  ]
}
```

Use a JSON string for a text literal, a JSON integer for a numeric
literal, or a whole-value `${name}` reference to a named capture for
either type. Each rule must provide the fields required by its event
shape. `src_endpoint.ip` is optional and available for every class.

| Class UID | Required fields | Additional class fields |
| --- | --- | --- |
| 1007 | `activity_id`, `process.cmd_line` | `actor.user.uid`, `status_id` |
| 3001 | `activity_id` | `actor.user.uid`, `status_id`, `user.uid`, `user.name` |
| 3002 | `user.name`, `status_id` | |
| 4002 | `http_request.http_method`, `http_request.url.path`, `http_response.code` | |

Activity IDs are 1 for Process Activity and 1 or 6 for Account Change.
Status IDs are 1 or 2. HTTP response codes range from 100 to 599.
Numeric captures use unsigned decimal digits. IPs must be bare IPv4
or IPv6 addresses and are normalized. Mapped paths retain the exact
string supplied by the rule, including percent escapes.

Bog validates the whole file before opening storage or listening.
Configuration errors exit with status 2 and identify the filename and
the offending rule or field where applicable. The file is limited to
1 MiB and 128 rules. Each pattern may have up to 64 captures and 2,048
compiled instructions, with an aggregate compiled complexity limit
that also accounts for character classes.

Built-ins take precedence. Otherwise, Bog tries the rules in file
order and uses the first matching rule that yields a valid event. A
missing or invalid capture value lets the next rule run. The original
line remains the source for raw search and for the event's `line`
field. Event scans charge the existing query work budget for each
attempted expression and reserve regexp scratch through the regular
scan admission path.

One immutable `ingest.EventProjector` serves WAL append, event index
replay, replacement-tail indexing, and exact event query verification.
The retained catalog carries the same projector into each installed
generation for retained sidecar indexing in #192. Derived caches can
key on the projector's SHA-256 mapping identity. It incorporates the
built-in posting and audit revisions and, for a nonempty rule set, the
local projection revision and canonical JSON. Object member order and
formatting preserve the identity. Rule order and rule contents affect
it. A startup without a file and an empty rule array use the same
built-in identity.
