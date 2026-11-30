# ADR 0059 — Incident timeline snapshots

GET /timeline reads a single admitted transient retained snapshot in bounded pages, ordered by timestamp and append position. It retains the newest 100 exact matches and their immediate unfiltered neighbors within the requested half-open bounds. An additional match proves omission. Capture ownership lasts through delivery and participates in query shutdown and resource accounting.

GET /timeline accepts RFC3339 start and optional end, and exact key (user, host, request) and value. Blank end covers the supported timestamp domain and remains blank in pivots. OpenSSH and Common Log Format recognition shares the event mapper; application identifiers are complete whitespace-delimited fields. Query values are decoded once.

The HTML has a labeled timeline-results region, including empty and omission states. Each result carries its stable source append position in data-row-id and exposes details, raw context, mapped OCSF fields, and bounds-preserving URL-encoded pivots. An optional embedded /ui/timeline-watch.js hook is enabled only when the asset exists.

## Shared incident timeline

GET /projects/timeline applies the same filter to the projects where the
authenticated account has search permission. The shared home page links to
it when at least one project is searchable. The route returns 401 without
valid credentials and 403 without a searchable project.

One query slot and one work budget cover the search and delivery. HTTP
opens each authorized project's retained Watch baseline in turn. Each
source is pinned for its scan, with capture and scan reservations drawn
from the shared project pool. Owned match lines, projections and context
survive source release and are charged to the response pool along with the
prepared HTML. Each project contributes its own committed snapshot at
capture time. A refusal or scan error aborts the entire window.

The combined window keeps the newest 100 matches in ascending timestamp,
project ID and append ordinal order. Each row's identity consists of the
project ID, timestamp and source append ordinal. The preceding and
following rows come from the same project's unfiltered snapshot and must
fall within the requested half-open range. Watch repeats the authorized
GET for the displayed filter and updates the page only after a complete
successful response.

The combined-window callback receives the complete ordered rows, omission
state, and the request's response reservation and work budget. A consumer
can prepare and deliver its output within the callback while the owned
window is still charged. A report can resolve selections against this same
window after applying its own export authorization.
