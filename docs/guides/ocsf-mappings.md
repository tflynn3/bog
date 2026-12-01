# Map local log formats to OCSF

Bog can project your own raw lines into the four supported OCSF event classes using a JSON mapping document. Standalone mode loads a file at startup; shared mode also supports live project updates. The raw line and its ingest timestamp remain unchanged. Event search and the browser use the same projections and filters as built-in events. See [OCSF event search](ocsf-events.md) for the query contract.

## Try a mapping

On Linux, build Bog and create the data directory as in the [quickstart](../../README.md#quickstart). Save this file as `rules.json`:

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

Start the server with the file and, in another terminal, ingest and search a matching line:

```sh
./bog -data-dir ./data -addr 127.0.0.1:8080 -ocsf-mappings rules.json
```

```sh
printf '%s\n' '{"ts":"2025-01-01T00:00:00Z","line":"login user=ana ip=192.0.2.7"}' | curl -i -X POST http://127.0.0.1:8080/ingest --data-binary @-
curl --get 'http://127.0.0.1:8080/events' \
  --data-urlencode 'start=2025-01-01T00:00:00Z' \
  --data-urlencode 'end=2025-01-02T00:00:00Z' \
  --data-urlencode 'class_uid=3002' \
  --data-urlencode 'user.name=ana'
```

The successful ingest returns 204. The event result includes the original line, `user.name` of `ana`, `status_id` of 1 and `src_endpoint.ip` of `192.0.2.7`.

## Rule format

Each rule has a `class_uid`, a Go regular expression `pattern`, and a `fields` object keyed by dotted OCSF field names. Go expressions match leftmost first; anchor a pattern with `^` and `$` to match the entire line. A field value is a JSON string literal, JSON integer literal, or a whole-value `${name}` reference to a named capture. Numeric captures must contain unsigned decimal digits. Interpolating a capture into a longer string is unsupported.

| Class | Required fields | Other supported fields |
| --- | --- | --- |
| Process Activity `1007` | `activity_id`, `process.cmd_line` | `actor.user.uid`, `status_id`, `src_endpoint.ip` |
| Account Change `3001` | `activity_id` | `actor.user.uid`, `status_id`, `user.uid`, `user.name`, `src_endpoint.ip` |
| Authentication `3002` | `user.name`, `status_id` | `src_endpoint.ip` |
| HTTP Activity `4002` | `http_request.http_method`, `http_request.url.path`, `http_response.code` | `src_endpoint.ip` |

Process activity ID is 1; account activity ID is 1 or 6. Status ID is 1 or 2, and HTTP response code is 100–599. IP addresses must be bare IPv4 or IPv6 addresses and are normalized. Mapped paths preserve the supplied string, including percent escapes.

Built-in mappings run first. Otherwise rules run in file order; the first match that produces a valid event wins. An invalid or missing captured value allows the next rule to run. Unmatched lines remain available in raw search.

## Operate and change rules

Bog validates the whole regular file before opening storage or listening. Configuration errors report the file and, where applicable, the rule or field, and exit with status 2. The file is limited to 1 MiB and 128 rules; patterns are also bounded in capture count and compiled complexity. See [ADR 0058](../adr/0058-ocsf-event-projection.md) for the limits.

In standalone mode, rules are loaded at startup, so restart Bog after editing the file. Adding, changing, or removing rules changes projection for retained history as well as new rows; Bog rebuilds derived event indexes when the mapping identity changes. Equivalent JSON formatting or object member order does not change that identity, but rule order and contents do. During event-index recovery, raw search remains available. Mapping attempts consume query work and scan resources, so complex or numerous rules can affect admission and search costs; see [query admission](../query-admission.md).

## Preview and apply shared-project mappings

In shared mode, `ocsf_mappings` under a project’s `project_options` supplies its initial file; `-ocsf-mappings` is a standalone flag. Rules apply only to that project. An account with `search` can preview a candidate; applying it and reading build status require both `search` and `manage_mappings` for that project. Add those grants to the private configuration and restart after changing the account configuration. See [shared mode](shared-mode.md#permissions-and-routes).

Using the `rules.json` above, and an account named `mapping-operator` with both grants for `operations`, enter its password when curl prompts:

```sh
curl -u mapping-operator -X POST \
  'http://127.0.0.1:8080/projects/operations/ocsf-mappings/preview?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&limit=10' \
  --data-binary @rules.json
curl -i -u mapping-operator -X PUT \
  'http://127.0.0.1:8080/projects/operations/ocsf-mappings' --data-binary @rules.json
curl -u mapping-operator 'http://127.0.0.1:8080/projects/operations/ocsf-mappings/status'
```

Preview reads a bounded snapshot in the half-open time range and returns JSON counts `examined`, `mapped`, and `unmapped`, plus raw rows with an `event` object or `null`. It does not change the active mapping. Built-in projections still take precedence. Preview is subject to query admission and work limits.

A valid PUT returns 202 when the build is accepted, not when it finishes. Poll status for `building`, `ready`, or `failed`. While the build runs, collection and raw search continue and the previous mapping remains active; `ready` means the new mapping is searchable for retained and incoming events. A failed build leaves the previous mapping active. Invalid documents return 400, and a concurrent build returns 409. The selected mapping persists across restart and is included in shared backups; it takes precedence over the configured initial file. Submit `{"mappings":[]}` to apply built-in projections only. Existing pinned readers retain their captured view.
