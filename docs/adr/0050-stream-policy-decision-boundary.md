# ADR 0050 — Stream-policy decision boundary

**Status** — Accepted for staged registration in Cycle 199, startup-only
identity-policy activation in bog/4.0/O1, and investigation in bog/4.0/O2.

## Context

#137 owns the decision engine in `internal/streampolicy`. The
shared-deployment contract requires current authorization for each
operation and redaction before ingest data becomes durable. The
retained-history cutover in #108 has its own promotion and
qualification criteria. A standalone engine can exercise policy semantics
while that work proceeds. Shared deployment requires later integration
across HTTP, storage, and export.
[#137 engine implementation](https://github.com/tflynn3/bog/issues/137),
[Shared-deployment contract](../shared-deployment/stream-authorization-redaction.md),
[Retained runtime promotion](0049-retained-runtime-promotion.md)

## Decision and redaction interface

`internal/streampolicy` owns immutable policy snapshots, atomic activation
of a validated revision, grant evaluation, and stream-local redaction and
masking rules. The proposed #137 interface uses the following semantic
contract. Agree the concrete Go API with #137 before extending it.

- Evaluate one operation using a trusted stable principal ID and canonical
  tenant and stream IDs from the caller. Ingest, query, and export grants
  are independent. A successful decision captures the scope, operation,
  and applicable rules and versions from one coherent snapshot. The
  authorization check at admission orders the request against policy
  activation. An acknowledged update governs subsequent admissions. A
  previously admitted operation may finish under its captured policy,
  subject to the final export publication check.
- Fail closed on unknown scope, absent grant, or unavailable authority.
  Return typed, non-sensitive outcomes for the caller to map to the public
  contract. HTTP owns credential authentication, selector resolution in
  trusted tenant context, uniform denials for unknown and inaccessible
  streams, and error precedence. Keep credentials, tokens, request values,
  and raw underlying errors outside decision diagnostics.
- For each query page, capture the current grant and effective masking
  rules and version together. Check authorization before examining a
  cursor. The authenticated cursor binds the principal, canonical scope,
  query, snapshot position, and masking version. HTTP owns token
  authentication, expiry, and invalid-cursor responses. An authorized page
  uses the same masking decision for cursor checks, matching, lookahead,
  byte limits, and encoding. Grant-only changes preserve the masking
  version. Each effective masking change gets a fresh stream-local version,
  including disabling masking or restoring earlier rules.
- An ingest admission captures one redaction policy and version. The batch
  redaction operation accepts the entire validated batch in memory and
  returns the sanitized lines in input order with the applied version.
  Failure on any row returns no sanitized batch and a non-sensitive error.
  The caller owns input validation and size limits, serialization and
  validation of the complete transformed batch, and deriving both durable
  bytes and published rows from that result. Append follows only after
  those checks pass. Missing or unavailable redaction fails closed.
- Authorize each ingest retry before lookup. Keyed ingest owns the scoped
  key, original-request fingerprint, recorded outcome, and atomic
  persistence with the sanitized batch. An authorized exact replay
  returns the original result under its recorded redaction version
  without redacting again or appending a second time.
  Export checks the current grant at admission, immediately before
  publication, and at every retrieval. The export caller coordinates
  the final check with publication and authenticates the artifact scope.
  A revoked publication creates no retrievable artifact.

Keep the engine free of direct and transitive dependencies on other
root-module packages. Callers supply trusted inputs and own transport,
retry lookup, persistence, and artifact I/O. Server-side callers may
consume the engine once the wiring meets activation criteria.
Operator commands, evidence producers, and verifier support stay
independent of the engine, including through intermediate packages.
`verify/stream-policy` supplies its own expected decisions and observes
the candidate across its public and durable boundaries. #137 can use
the same contract cases in engine unit tests. The new fitness test
checks production imports with Linux build selection on amd64 and arm64.
Its fixtures cover the absent-engine baseline, the staged and wired
shapes, and forbidden direct and indirect dependencies.
[Engine fitness test](../../internal/archtest/stream_policy_engine_boundary_test.go),
[Verifier independence test](../../internal/archtest/stream_policy_boundary_test.go),
[Verifier adapter contract](../../verify/stream-policy/README.md)

## Staged ownership and registration

The #137 implementation owner in Core Engineering owns the staged
library, its policy API, and unit and race evidence for revision
activation, revocation, cross-stream and cross-principal decisions,
masking versions, and all-or-nothing batch redaction. Security
Verification owns independent stream-policy conformance. Core
Architecture owns the package registry and SYSTEM.md.

The #137 engine landed before its registry entry. At
`74e56a7d2f46abd010eb0a86414b179fff06ecae`, the Linux amd64 and arm64
inventories show zero direct root-module production imports from
`internal/streampolicy` and no path to it from `cmd/bog`. Register the
engine as staged and record its ownership and activation criteria in the
staging declaration. Update the measured inventory, Staged subgraph,
and package role table in SYSTEM.md with the registry repair.

Core Architecture serializes the shared registry and SYSTEM.md edits
with #108 promotion. Recheck write leases at dispatch and confirm the
file handoff. If promotion holds the files, land the repair through its
ordered queue. Give the landed repair SHA to the retained promotion
owner for rebase and run the architecture suite on the composed revision
to verify both Linux graphs, staging declarations, and diagram parity.
[Package role parity](0019-package-role-governance.md),
[Fitness and registry ownership](../architecture/SYSTEM.md#fitness-and-registry-ownership)

## Startup-only activation in bog/4.0

O1 composes `internal/streampolicy` from a service-owned 0600 or 0400
JSON file before listening. The command declares one stream per canonical
project ID in the installation's local tenant and activates one immutable
revision with an explicit identity redactor and empty masking rules. The
operator restarts Bog to change grants or accounts. Only the SHA-256
password digests are retained by the HTTP authenticator. The listener
uses a literal loopback address.

- HTTP accepts unauthenticated GET `/healthz`. All other routes require
  Basic authentication. Each exact project operation checks its grant
  before method dispatch, payload decoding, or cursor authentication.
  Missing projects and forbidden grants share the same 403 response.
- Send admits ingest to the project's retained owner. HTTP verifies the
  whole batch against the identity policy before passing its validated
  bytes and rows to the WAL. The WAL remains the durability authority.
- The authenticated project list includes only projects admitted for search.
  Exact workspace, query, event, tail, timeline, and Watch routes check
  search before method selection, filter parsing, or token handling. The
  router attaches the authenticated account and canonical project as
  trusted request context after admission. The browser uses that scope for
  project URLs. Investigation handlers use the selected retained owner
  and share admission and query resource limits across projects.
- Raw cursors and Watch tokens authenticate the account and project with
  the issuing API's restart-local key. Watch uses a separate token domain
  and authenticates the token before session lookup or retirement. The
  session checks its bound filters and tracks its result revision.
- Export admission is separate. O3 uses that grant for export and
  timeline report and binds any continuation or artifact to the
  admitted scope. The project report must check both search and export
  before reading any selected rows. The final publication and retrieval
  checks apply when those operations are implemented.

The O1 activation evidence covers independent and uniform grant decisions,
cross-project and cross-account raw cursor rejection, startup refusal,
and exact durable ingest and replay after restart. The engine is wired
from the serving command and HTTP on Linux amd64 and arm64. Standalone
HTTP keeps its existing admission and cursor behavior.

## Evidence for dynamic policy and additional operations

The evidence below applies when the server adds live revisions, effective
redaction or masking changes, keyed ingest, or the corresponding export
and restore operations. The startup identity policy has no live
activation or transformation rules.

| Boundary | Evidence from the serving candidate |
| --- | --- |
| Admission and paging | Exercise unauthenticated and denied requests, independent grants, canonical scope isolation, and same-tenant, cross-tenant, and cross-principal attempts. Demonstrate revocation and regrant, masking revision changes including rollback to earlier rules, unaffected stream cursors, uniform denials, and rejection of pre-restart cursors. |
| Durable ingest and replay | Inspect the actual committed range and independently decode it. Verify exact sanitized rows and durable replacement witnesses, including escaped and Unicode input. Force a redaction failure in a multi-row batch and verify zero partial commit or publication. Repeat byte and row checks after restart. |
| Keyed retry | Prove current authorization before retry lookup, scoped keys and conflicts, replay of the recorded outcome across policy revisions, and atomic batch and disposition recovery after ambiguous responses and crashes wherever keyed ingest is enabled. |
| Export and restore | Prove scope and redaction in authentic artifacts, revocation at the publication barrier with no retrievable artifact, and uniform denial for revoked and absent-ID retrievals. For writable restore, prove target-policy compatibility or redaction before durable writes and exact scoped replay after restart. |

Masking evidence requires a distinct, previously unused cursor for each
assertion. Use separate successful baseline resumes under the original and
changed rules. After an acknowledged change, require the standard 400 for an
original-policy cursor. Require the standard 403 during revocation, then the
standard 400 for a different original-policy cursor after regrant. A
changed-policy cursor issued before revocation must resume after regrant.
After restoration, require the standard 400 for unused cursors issued under
both earlier policies. Hold separate unaffected-stream cursors for successful
resumes after the change and after restoration. Compare exact scoped rows and
NDJSON for successful resumes and for fresh queries and literal searches under
both changed and restored rules. Reused witnesses leave the masking evidence
incomplete because prior presentation can itself invalidate a cursor.

Candidate observation and revision comparison decode successful query
bodies with the same independent verifier decoder. An empty body represents
zero rows. Each record is one newline-terminated UTF-8 JSON object with
exactly one string value for each of the decoded keys `ts` and `line`.
Duplicate decoded keys, unknown fields, nulls, malformed records, and trailing
data are evidence violations. Compare decoded timestamps and lines in wire
order, including repeated rows. A missing body for expected rows leaves
revision evidence incomplete. On denial, the verifier still detects
row-shaped data with extra fields or a missing final newline.

Security Verification runs the independent candidate and revision
scenarios with bounded adapters against the same clean serving revision
on native Linux amd64 and arm64. Each runner uses its own SHA-256-pinned
binary. Record the revision, both binary digests, the observed results,
and cleanup. Synthetic fixtures
qualify the verifier; missing observations leave activation evidence
incomplete. Review storage format and any explicit legacy migration
under the shared-deployment contract before enabling migration.
[Candidate and revision scenarios](../../verify/stream-policy/README.md),
[Retry production acceptance](../ingest-retries.md#production-acceptance)
