# ADR 0059 — Incident timeline snapshots

The Incident timeline reads a single admitted transient retained snapshot in bounded pages, ordered by timestamp and append position. It retains the newest 100 exact matches and their immediate unfiltered neighbors within the requested half-open bounds. An additional match proves omission. Capture ownership lasts through delivery and participates in query shutdown and resource accounting.

GET /timeline accepts RFC3339 start and optional end, and exact key (user, host, request) and value. Blank end covers the supported timestamp domain and remains blank in pivots. OpenSSH and Common Log Format recognition shares the event mapper; application identifiers are complete whitespace-delimited fields. Query values are decoded once.

The HTML has a labeled timeline-results region, including empty and omission states. Each result carries its stable source append position in data-row-id and exposes details, raw context, mapped OCSF fields, and bounds-preserving URL-encoded pivots. An optional embedded /ui/timeline-watch.js hook is enabled only when the asset exists.
