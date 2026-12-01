# ADR 0061 — Shared timeline event counts

**Status** — Implemented for bog/5.4/O1 in [#210](https://github.com/tflynn3/bog/issues/210).

## Request and result

`GET /projects/timeline/counts` uses the shared listener's Basic
authentication and current project search grants. The unsubmitted page is
available to accounts with at least one searchable project. A count request
takes `start` and `end` in RFC3339, a positive whole-second `step`, an OCSF
`class_uid`, and a `group`. Group by `project` or by a projected field
for that class. The class and optional exact predicates have the same
validation as [event search](0058-ocsf-event-projection.md). HTTP method
is available as a grouping field.

Buckets are half-open, anchored at the requested start, and limited to
120. The last bucket ends at the requested end. Project series include
every searchable project. Field series include the present projected
values observed after all request predicates, across searchable projects.
Each series includes every bucket, with zero for empty cells. Each match
represents one committed row, so identical appends count separately.

## Exhaustive event scans

A zero `EventRequest.Limit` asks `EventCapture.Scan` to visit every exact
match in `[Start, End)`. A positive limit keeps the existing event search
behavior. An exhaustive scan succeeds only on exhaustion. It visits
the captured raw row and its mapping-aware projection in timestamp and
append order. Visitors borrow them for a single call and may stop the
scan with an error. Consumers that keep data copy it into independently
reserved storage. The command supplies the same retained source to both
HTTP consumers, including the combined history and ordinal order for
[paired volumes](0060-local-volume-membership.md).

The shared route holds one query slot and the search admissions for its
authorized projects. It opens each project's capture once, in project ID
order, against the shared capture and scan pools. Each project contributes
the committed view at its own capture time, as in the
[shared incident timeline](0059-incident-timeline-snapshots.md).
One work meter covers acquisition, scans, aggregation, HTML preparation and
delivery. The response pool covers owned series, bucket state, render
scratch and the buffered HTML. Success is published after all scans and
releases succeed and the complete response fits. Work or capacity
exhaustion returns 503 before any count table is sent. A release failure
also aborts the response.

## Count cells for drill-down

A count cell is identified by the request's class and exact predicates,
its grouping field, one typed series value, and one bucket's exact UTC
start and exclusive end. The value is a project ID, an exact projected
string such as `user.uid`, or a numeric projected ID or HTTP response code.
Absent projected fields have no series. The unsigned count stays numeric
through aggregation. The HTML uses row headers for series, column headers
with `data-bucket-start` and `data-bucket-end`, and decimal cell text.

A drill-down can use the cell's bounds and typed series selector with the
original predicates to rescan current captures. It must check search grants
again before scanning. A project cell restricts the scan to that project.
A field cell restricts matches by exact typed value within all projects
the caller can search. Counts carry no retained capture, cursor, or raw row
identity.
