# Linux benchmark and release stewardship

This guide covers v8.3.0 (`6142cc3634f465be06a71244073ab1aefbe39b11`). Use the backfill profile for developer comparisons, the frozen journeys for acceptance, and the native Linux workflow for release verification.

## Record the comparison

| Record | Include |
| --- | --- |
| Bog and benchmark driver | Full source revisions, clean or dirty state, build commands, Go version, target architecture and SHA-256 of the executables used. For Go binaries, save `go version -m` output. |
| Comparators | Source revision or release tag, artifact origin, architecture, archive and executable SHA-256, launch arguments and durability settings. For SQLite, capture the CLI or library identity, FTS5 configuration, journal mode and sync policy. |
| Fixture | Source archive names and hashes, generator revision and arguments, unshifted fixture SHA-256, replay date, time windows and SHA-256 of the actual request payloads. |
| Environment | Native architecture, kernel, CPU model, affinity, quota, `GOMAXPROCS`, memory and swap limits, filesystem and mount options, disk free space, cache state and concurrent load. |
| Measurement | Writer count, batch and row counts, complete receipts, errors, exact visible counts, checkpoint coverage, sample counts and timing boundaries. Hash the binaries before and after the run. |

## Run a paired developer profile

1. Generate the mixed Loghub fixture with `python3 bench/retained-history/mixed-loghub-fixture.py ARCHIVES OUTPUT --day YYYY-MM-DD`, substituting the archive directory, a new output path, and the replay day in UTC. The generator reads `OpenSSH.tar.gz`, `Apache.tar.gz`, `Linux.tar.gz` and `HDFS_1.tar.gz`. Use the same generated file for both engines. [Fixture generator](../../bench/retained-history/mixed-loghub-fixture.py)
2. Set `BOG_BACKFILL_BINARY` to the pinned Linux Bog executable, `BOG_BACKFILL_FIXTURE` to the absolute NDJSON path, and `BOG_BACKFILL_WRITERS=8` for a local J3-shaped run. Run `go test ./cmd/bog -run '^TestStandaloneBackfillProfile$' -count=1 -v` on Linux. The driver requires complete 1,000-row batches. On success, it logs the payload hash, rate through the final empty `204`, and selected checkpoint coverage. [Developer checks](../../bench/retained-history/README.md#durable-backfill-developer-checks)
3. Run the same test serially against a fresh VictoriaLogs v1.55.0 listener. Keep the same fixture and CPU settings, set `BOG_BACKFILL_VL_URL` to its bare IPv4 loopback URL with port, and set `BOG_BACKFILL_VL_DATA_DIR` to its data directory for allocated bytes at +12 seconds. Its HTTP `200` is a buffered receipt. The driver checks the exact final visible count separately. Bog’s checkpoint segment bytes and VictoriaLogs’ whole-directory allocated bytes cover different sets of files. [Profile implementation](../../cmd/bog/ingest_admission_profile_linux_test.go)

The shipped v8.3.0 local ext4 pair used eight writers and `GOMAXPROCS=4`. Both engines completed 1,000 receipts and exposed one million rows. Preserve the identities below when citing this pair. [Shipped-binary evidence](../../bench/retained-history/evidence/8.3-backfill.md#final-shipped-binary-and-mixed-load-control)

| Engine | Executable SHA-256 | Rows/s |
| --- | --- | ---: |
| Bog v8.3.0 | `8ffdfa5b319958e8df76449ac23207af9d77d0f0c3a65f08887be2737e420e07` | 2,789,591 durable |
| VictoriaLogs v1.55.0 | `e7eedf479c1c3bc31a015989961e2d8ac10cc8716dfa0f31e67c2406195244a9` | 2,926,648 buffered |

The checked-in evidence also identifies the reconstructed unshifted fixture as `74506c99456e685f62381259f6e9b46638117b3bedb0368f1966084f752dee13` and a date-shifted local replay as `a1bfd517cfa404587c5298a0f19971dcb8506cf939ab872b8447396d6abd2d43`. Use the per-run payload hash when reproducing a particular observation. The local record identifies VictoriaLogs by version and executable hash. Its acquisition method and source commit are unrecorded. [Fixture and comparison evidence](../../bench/retained-history/evidence/8.3-backfill.md)

## Reproduce the managed Pod run

1. Use the verifier image digest and verifier source revision recorded for the run. Preserve the Pod manifest, resolved image ID, node, CPU and memory requests and limits, and mount configuration. The v8.3 image provisions a clean Bog v8.2.0 at `aec6c294dcf4f4ade473842e3984bd848f25a26d`, release archives of VictoriaLogs v1.55.0 checked by architecture, and SQLite 3.40.1 with FTS5. Record the installed hashes separately from the archive and image digests. [Verifier image recipe](https://github.com/tflynn3/bog-verifiers/blob/9072950d4ea211d9b8aea4d0a5f97d653fa32f41/Dockerfile) · [VictoriaLogs release](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.55.0)
2. For J3, mount writable, local disk-backed scratch at the path passed as `SLIPWAY_PARAM_BOG83_WORKDIR`. The `bog-linux-01` profile uses eight writers on ext4, with `/bog-workload` as the managed mount. The `gcp-us-central1` profile uses 16 writers on the provisioned Local SSD mount. Match resources, workload and receipt rules within each host’s comparison. Record each host independently. Overlay runs are diagnostic. [J3 replay driver](https://github.com/tflynn3/bog-verifiers/blob/9072950d4ea211d9b8aea4d0a5f97d653fa32f41/journeys/8.3/o1_j3.py) · [Local backfill evidence](../../bench/retained-history/evidence/8.3-backfill.md)
3. Inside the Pod, capture `uname -a`, `nproc`, `findmnt -T "$SLIPWAY_PARAM_BOG83_WORKDIR"` and the effective cgroup v2 `cpu.max`, `cpuset.cpus.effective`, `memory.max` and `memory.swap.max`. Save CPU throttling counters before and after, plus the effective `GOMAXPROCS`. A one-CPU quota and one-CPU affinity can yield different scheduling and latency. Use fresh data directories and record the cache policy. [Example of a managed arm64 measurement](../../bench/segment-layout/README.md#observed-trade-offs)
4. Pass the repository, branch and full candidate SHA through `SLIPWAY_PARAM_REPOSITORY`, `SLIPWAY_PARAM_BRANCH` and `SLIPWAY_PARAM_COMMIT`, or use the managed lease inputs accepted by the wrapper. Explicitly select the v8.3 journey IDs. Save `BOG_RESULT` or `result.json`, build metadata, and the Job and process logs before the Pod expires. Keep the checksum for the bundled `/fixtures/mixed-loghub.ndjson` and the hash after the harness shifts timestamps for replay. One verifier image recipe pins the bundled fixture to `11897126c0fe855fcb7de239bfefc96945e304ed41a809daa05a2db8300de32e`. Use the manifest from the image actually run. [Managed journey entry point](../../journeys/o1/run.sh)

```sh
# Inside the pinned Pod after setting the candidate inputs and profile GOMAXPROCS.
(cd /fixtures && sha256sum -c mixed-loghub.ndjson.sha256)
sha256sum /verifier/bog-v8.2.0 "$(command -v victoria-logs-1.55.0)" "$(command -v sqlite3)"
SLIPWAY_PARAM_JOURNEYS=bog/8.3/O1/J3 \
  SLIPWAY_PARAM_BOG83_HOST=bog-linux-01 \
  SLIPWAY_PARAM_BOG83_WORKDIR=/bog-workload \
  ./journeys/o1/run.sh
```

For the cloud run, select `gcp-us-central1` and pass its Local SSD mount. For strict live capacity evidence, provide an empty delegated cgroup v2 parent with memory and I/O enabled for its children. The runner needs permission to create leaves, set limits and move the child into them. [Capacity runner](../../bench/retained-history/README.md#live-qualification)

## Interpret acceptance evidence

| Journey | Evidence to preserve |
| --- | --- |
| J1 | Reconcile complete 32-writer receipts, the durable head, checkpoint coverage, exact searches and SSE delivery. The local v8.2.0 probe completed only 1,024 of 2,048 receipts after first-wave `503 busy` refusals. Its full intake rate and disk denominators are unavailable. |
| J2 | Preserve three paced runs with end-to-end raw and OCSF p95, complete response bodies, exact result counts and SSE receipt lag. Handler timing and four-processor results describe different measurements from one-CPU client round trips. |
| J3 | Require Bog’s durable rate to meet or exceed matched VictoriaLogs buffered throughput and beat SQLite on both qualified hosts. The local ext4 floor is also 2.2 million durable rows/s. The published eight-writer pair clears that floor and falls short of VictoriaLogs. The SQLite result via Python bindings is a local measurement. Frozen CLI and GCP qualification remain open in the shipped evidence. |

Record missing denominators as unavailable, with the cause and any completed work. A comparator refusal, missing executable or absent host run leaves the corresponding ratio or verdict unavailable. Use matched units and timing boundaries for ratios. Keep 32-writer controls separate from eight-writer qualification. [v8.3 backfill evidence](../../bench/retained-history/evidence/8.3-backfill.md)

Where the shared runner is available, use this one-CPU diagnostic. `--cpus 1` sets `GOMAXPROCS=1` and uses CPU affinity when supported. It can expose missing managed assets and client latency failures. Preserve the verifier’s `build.binary_sha256` and each journey status in the handoff.

```sh
bog-linux verify --journeys bog/8.3/O1/J1,bog/8.3/O1/J2,bog/8.3/O1/J3 --cpus 1
```

## Qualify the native Linux release

Dispatch the **Linux release verification** workflow with the full clean candidate SHA. Both native jobs must pass. The workflow pins the gate checkout to its workflow SHA and builds one candidate per job with Go 1.27.0 and cgo disabled. The amd64 job uses `GOAMD64=v1` and the arm64 job uses `GOARM64=v8.0`. Download each job’s `linux-release-evidence-*` artifact, including on failure. Check the revision, `binary.sha256`, build metadata, `linux-release-v1` fixture ID, producer statuses, reports, test events and cleanup. The dictionary journeys use a separately pinned Bog v0.2 baseline and checksum. [Linux release workflow](../../.github/workflows/linux-release.yml) · [Release verifier](../../verify/release/README.md)

The [Linux durability verifier](../../verify/linux/README.md) documents crash and ENOSPC evidence. The [live capacity contract](../../verify/release/README.md#live-capacity-evidence) requires both live scales with a 128 MiB memory cap and swap disabled. The checked-in [legacy arm64 capacity report](../../bench/retained-history/evidence/legacy-linux-arm64.json) is a historical baseline. The [segment layout workflow](../../.github/workflows/segment-layout.yml) publishes its own smoke and live candidate reports.
