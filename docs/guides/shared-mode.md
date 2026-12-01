# Shared mode

Shared mode gives a small team separate project histories and independent permissions on a single private Bog installation. It uses HTTP Basic authentication on a literal loopback listener. Use a secure authenticated transport or access layer when connecting from another machine; Basic credentials are not encrypted by HTTP.

## Configure and start

On Linux, build `bog` as shown in the [quickstart](../../README.md#quickstart). Create a separate, service-owned private data directory and a service-owned regular configuration file with mode `0600` or `0400`. The following example uses demonstration credentials; replace them before use and protect the file and shell history.

```sh
mkdir -m 700 ./shared-data
umask 077
cat > projects.json <<'JSON'
{
  "projects": ["operations"],
  "project_options": {"operations": {"write_concurrency": 2, "search_concurrency": 4}},
  "accounts": {
    "collector": {"password": "replace-collector-secret", "grants": {"operations": ["send"]}},
    "analyst": {"password": "replace-analyst-secret", "grants": {"operations": ["search", "export"]}},
    "operator": {"password": "replace-operator-secret", "monitor": true, "grants": {}}
  }
}
JSON
./bog -data-dir ./shared-data -project-config ./projects.json -addr 127.0.0.1:8080
```

Configuration is loaded at startup. It supports 1–8 projects and 1–256 accounts. Project IDs are 1–64 characters, starting with a lowercase ASCII letter or digit and continuing with lowercase letters, digits, `-`, or `_`. Grants reference declared projects and contain one or more distinct permissions. Each project has a separate retained owner beneath `bog.projects` in the data directory; keep that directory private and intact. Stop and restart Bog to apply account, project, source, and admission configuration changes. Shared-project OCSF mappings can also be applied while Bog is running.

## Permissions and routes

Except for `GET /healthz`, shared routes require Basic authentication. The root page lists projects for which the account has search access. An account with `"monitor": true` also sees installation status there and can read `GET /statusz`. Monitoring is independent of project grants; a monitor-only account has an empty `grants` object and cannot search or export project data. Project routes use the prefix `/projects/<project>`:

| Permission | Project routes | Access |
| --- | --- | --- |
| `send` | `POST /ingest` | Append a validated batch to this project |
| `search` | `/`, `/query`, `/events`, `/patterns`, `/patterns/rows`, `/tail`, `/timeline`, `/timeline/watch`, `POST /ocsf-mappings/preview` | Browser, searches, captures, live views, and mapping preview |
| `search` and `manage_mappings` | `PUT /ocsf-mappings`, `GET /ocsf-mappings/status` | Apply mappings and inspect build status |
| `export` | `GET /export` | Paginated raw NDJSON export |
| `search` and `export` | `POST /timeline/report` | Download an offline incident report |

The independent `backup` account capability authorizes `POST /backups` when `-backup-dir` is configured. It does not grant access to project searches or exports. See [backup and restore](backup-restore.md#shared-installations) for an authenticated example and the bundle's contents.

The shared home page also links to `GET /projects/timeline`, which searches all projects accessible to the account. `POST /projects/timeline/report` exports selected entries when the account has both search and export permission for every selected project. The shared timeline also links to `GET /projects/timeline/counts` for event counts and original-line drill-down across searchable projects, and `GET /projects/timeline/changes` to compare patterns across adjacent windows. See the [incident timeline guide](incident-timeline.md#shared-project-timeline) for ordering, snapshot behavior, and [event counts](incident-timeline.md#compare-event-counts), and [pattern changes](incident-timeline.md#compare-pattern-changes).

A missing or incorrect credential returns 401; an account without the required project grant receives 403. Project captures are scoped to the issuing account and project. Use the same account, project, and route for continuations; retire unused search captures through the project query route. The query bounds, ordering, and cursor rules in the [query capture guide](query-captures.md) also apply to project export.

For example, after starting the configuration above, enter the appropriate password when curl prompts:

```sh
printf '%s\n' '{"ts":"2025-01-01T00:00:00Z","line":"hello"}' | \
  curl -i -u collector -X POST http://127.0.0.1:8080/projects/operations/ingest --data-binary @-
curl -u analyst 'http://127.0.0.1:8080/projects/operations/query?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&contains=hello&limit=10'
```

Open <http://127.0.0.1:8080/> and sign in as an account with search permission to use the project browser. The [incident timeline guide](incident-timeline.md) describes timeline searches and reports. Sign in as the operator to view installation status, or run `curl -u operator http://127.0.0.1:8080/statusz` and enter the password when prompted. See [monitoring](monitoring.md) for the status fields and response behavior.

## Project sources and mappings

Use `project_options` in the same configuration file to assign local application files and journals to individual projects. Each follower writes to its project's history and keeps its checkpoint with that project. See [source following](source-following.md#assign-sources-to-shared-projects) for a configuration example, input requirements, and recovery guidance.

A project can also set `"ocsf_mappings": "/path/to/mappings.json"` in its options. The rules apply to that project's retained and incoming rows; other projects use their own mappings or built-in projections. The configured file supplies the initial rules until a mapping is applied through the API; an applied selection persists across restart. See [local OCSF mappings](ocsf-mappings.md#preview-and-apply-shared-project-mappings) for preview, live application, and recovery behavior.

## Per-project concurrency limits

The optional `write_concurrency` and `search_concurrency` members of a project's `project_options` limit simultaneous operations for that project. The example above sets both. Omit either member to leave that project uncapped for that operation; an explicit zero is invalid. Changes take effect after restart.

| Option | Accepted value | Operations counted |
| --- | --- | --- |
| `write_concurrency` | Integer from 1 to 3 | Project HTTP ingest and local file and journal follower appends. |
| `search_concurrency` | Positive integer less than both `-query-concurrency` and 64 | Project raw, event and pattern searches, exports, timelines, Watch, reports, event counts, count drill-downs and pattern changes. |

The default `-query-concurrency` is 8, so the largest valid search limit with the default is 7. These caps leave room for other projects but do not reserve capacity: all projects still share global admission and storage resources. A cross-project timeline or report must acquire a search slot for every authorized project it scans; if any is full, the request is refused and the acquired slots are released. Slots remain held through response delivery.

At a project cap, HTTP returns 429 with `application/problem+json` and detail `Project write limit reached.` or `Project search limit reached.` A refused ingest has not been appended; retry with backoff. Followers wait and retry when their project's write cap is full. Other resource limits can still produce 503 responses; see [ingest retries](../ingest-retries.md) and [query admission](../query-admission.md).

A monitor can inspect `project_limits` in `GET /statusz` or the shared status panel. Each project has `writes` and `searches` objects with `limit` (`null` when uncapped), `in_flight`, `at_limit`, and `refused`. Counts are process-local and reset on restart. See [monitoring](monitoring.md#shared-installation-status).

## Operational limits

Shared mode requires a literal loopback address and numeric port. It supports `-additional-data-dir` and `-backup-dir`; see [local volumes](local-volumes.md) and [backup and restore](backup-restore.md). It cannot be combined with `-check-storage`, `-storage-check-format`, `-export-stopped`, `-verify-upgrade-from`, `-follow-file`, `-follow-journal`, `-journal-file`, or `-ocsf-mappings`. Shared `GET /statusz` provides installation-wide status to monitor accounts. Standalone `/ready`, `/metrics`, and `/checkpointz` are not exposed in shared mode. Built-in event projections remain available, and project options can supply local mappings and followers. Shared owners share query and ingest admission resources, so capacity pressure in one project can affect others. Plan for the limits described in the [system architecture](../architecture/SYSTEM.md).
