# ADR 0062 — Shared upgrade receipt

**Status** — Implemented for preparation in [#212](https://github.com/tflynn3/bog/issues/212).
Same-host startup consumes this contract in the follow-up track.

## Rehearsal

`bog prepare-upgrade -backup BUNDLE -work-dir DIR` takes a completed shared
v5.4.0 backup and an existing empty directory owned by Bog's effective user
with mode 0700. Bog pins the inputs and checks path containment, mount aliases,
and the source identities recorded in the bundle before creating a private
child of the work directory. The operator keeps those directory trees and the
mount topology stable during the command. The source can continue ingesting,
serving queries, and running maintenance. The rehearsal needs no source
storage lock or access to the source's configuration and mapping files.

The command uses the shared restore transaction to verify and materialize
each image, preserving the time, bytes, and append order of the raw history.
It loads the restored project configuration and the bundled active mappings,
then uses the normal shared storage recovery path on those copies. It checks
each recovered project's committed ordinal in each volume against that
image's verified row count, including empty images. It closes all recovered
owners and removes its own scratch before reporting success. Validation,
restore, recovery, cleanup, and cancellation errors suppress the receipt.
The command starts no listener or followers.

## Receipt version 2

Success writes one newline-terminated JSON object to stdout. The object has
six fields.

| Field | Value |
| --- | --- |
| `version` | Integer schema version, currently 2. |
| `candidate_sha256` | Lowercase hexadecimal SHA-256 of the running candidate executable, read from a pinned `/proc/self/exe` descriptor. |
| `rows` | Verified backup row count across all project images. |
| `recovery_point` | Lowercase hexadecimal SHA-256 of the shared backup manifest, as returned by `POST /backups`. |
| `source_volumes` | Ordered array of captured volume records. Each contains the canonical absolute `path`, the two signed 32-bit `filesystem` ID components, and the unsigned 64-bit directory `inode`. Original or sole volume comes first, and additional volume comes second when present. |
| `settings_sha256` | Lowercase hexadecimal SHA-256 of the effective shared project settings, computed by the command-local `upgradeSettingsDigest`. |

The settings digest covers the decoded project configuration, including
accounts, passwords, grants, and project options, and each project's effective
OCSF projector identity. Its input is the UTF-8 prefix
`bog/shared-upgrade-settings/v1` followed by a newline and deterministic
JSON with `config` and `mappings` members. Project IDs and grant permission
lists are sorted, there is one options entry per project, and mapping paths
are cleared before encoding. The `mappings` object associates each project ID
with the lowercase hexadecimal projector identity. That identity follows
[ADR 0058](0058-ocsf-event-projection.md) for canonical mapping content, rule
order, and the built-in projector. This normalization gives a restored
mapping file and a live applied selection the same digest when they yield
the same projector. Keep the receipt private as installation metadata.

## Startup consumer

The receipt binds the rehearsal to the candidate executable, ordered live volume identities
and resolved settings. Under the regular owner locks, compare the live
volume records and compute the settings digest using applied mapping
selections in their normal precedence over configured defaults. Check
these before writable recovery and listener publication so an installation
with changed settings can still be restarted with the previous version.
The backup count and recovery point describe the rehearsed cut. The live
installation can have acknowledged more rows since that cut, so startup
recovers the live authorities according to their committed boundaries.

The procedure uses the restore and recovery composition in
[ADR 0026](0026-command-owned-retained-storage-composition.md) and paired
membership in [ADR 0060](0060-local-volume-membership.md). The existing
stopped export and NDJSON upgrade verification retain their membership
fences and command contracts.
