# ADR 0064 — Shared timeline pattern changes

**Status** — Implemented for bog/7.0/O1 in [#221](https://github.com/tflynn3/bog/issues/221).

The shared Incident timeline links to `GET /projects/timeline/changes`.
The shared dispatcher authenticates the account. At least one project
search grant is required for the form and for a comparison. A submitted
comparison takes one RFC3339 value each for `start`, `split`, and `end`.
The instants increase strictly and describe equal durations at nanosecond
precision. Baseline is `[start, split)` and incident is `[split, end)`.

## Retained comparison

HTTP holds one shared query slot and acquires search admission for every
authorized project before opening any capture. It visits the projects in
ID order and pins each project's committed checkpoint and WAL prefix with
`TimelineWatchSource`. Each nonempty prefix is read once with `Delta`,
bounded by the captured exclusive `NextOrdinal` and the two outer time
bounds. Completion requires reaching that ordinal. Each project supplies
the committed snapshot at its own capture time. Its capture closes before
the next project opens. A scan or close error aborts the comparison.
[Shared timeline snapshots](0059-incident-timeline-snapshots.md)

Every matching append contributes once, including identical rows. The
pattern lexer and shape identity are shared by all projects. They operate
on raw committed lines and lexical capture slots without relying on the
learner's catalog or refresh progress. A line the bounded lexer cannot
classify has a separate literal identity. A display label can be shorter
than the shape it represents.

Thresholds apply after merging all project counts. New requires zero
baseline matches and at least five incident matches. Rising requires a
positive baseline, at least three times the baseline count, and at least
five additional matches. Findings sort by kind (New first), descending
incident count, label, and shape identity. Each project keeps its earliest
incident position by event time and append ordinal. Projects with incident
matches appear by earliest event time and then project ID. Baseline-only
projects follow in project ID order and contribute to the baseline total.

The existing shared pools cover capture slots, scan buffers, owned shape
and project state, HTML scratch, and the buffered response. One work
meter covers scanning, normalization, aggregation, ordering, preparation,
and delivery. Work or capacity exhaustion returns 503 before the server
sends a result page. [Query resource construction](0055-retained-query-resource-construction.md)

## Evidence extension

The shared handler constructor can supply a `PatternChangeEvidenceFactory`.
Each admitted comparison calls it with the request context, validated
window, and request meters. The default comparison skips evidence
collection and allocation.

During `Delta`, `Record` receives the opaque shape key, authorized project
ID, borrowed row, and live originating capture each time a row becomes
that project's earliest incident match in the shape. A candidate can be
superseded by an earlier timestamp or a lower ordinal at the same
timestamp. The collector can consult the live capture synchronously. It
must meter any additional reads and reserve concurrent scratch before
doing them. It must copy and reserve any borrowed bytes it keeps. Capture
and row borrows end when `Record` returns.

After all captures close and thresholds and ordering are applied,
`Prepare` can attach owned `PatternChangeProjectEvidence` to the qualifying
results, including the exact example row and optional typed neighboring
rows. The collector's reservation is independent of the summary's
reservation and lasts through delivery. `Prepare` charges work and memory
for evidence preparation and template scratch. Both result preparation
and the complete HTML render must succeed before sending the page. The
summary invokes the empty named `patternChangeEvidence` block for each
finding. A dedicated embedded partial can define that block when the
extension is wired.
