# Linux benchmark and release stewardship

Use this guide to record a reproducible comparison and to distinguish a developer benchmark from release qualification. It covers the shipped line through v8.2.0 (`aec6c294`); later experiments are labeled separately in their evidence.

## Before comparing

| Record | Why it matters |
| --- | --- |
| Full candidate revision, clean/dirty state, build command, Go version, build metadata and executable SHA-256 | A source revision alone does not identify the executable that served requests. Hash the binary before and after the run. |
| Comparator version or revision, origin, build or download method, architecture and executable SHA-256 | A name such as VictoriaLogs is not a reproducible denominator. Record its configuration and durability semantics too. |
| Fixture source archives and hashes, generator revision and arguments, generated file and request payload hashes | A shifted time band changes fixture bytes. Compare identical batches and record row counts, line sizes and query windows. |
| Kernel, native architecture, CPU allocation, `GOMAXPROCS`, memory and swap limits, filesystem and mount, free space and cache state | Storage, throttling and cache differences can dominate a result. Record concurrent load and use fresh data directories. |
| Receipts, errors, exact result counts, checkpoint coverage, sample counts and timing boundaries | Throughput or latency without completed work and correctness evidence is not a qualification result. |

The [retained-history runner](../../bench/retained-history/README.md) describes the live and legacy fixtures, cgroup requirements, profile test and mixed Loghub generator. Its [8.3 backfill evidence](../../bench/retained-history/evidence/8.3-backfill.md) is later developer evidence, not a v8.2 release claim. For example, one local eight-writer comparison records the unshifted corpus hash `74506c99456e685f62381259f6e9b46638117b3bedb0368f1966084f752dee13`, timed fixture hash `a1bfd517cfa404587c5298a0f19971dcb8506cf939ab872b8447396d6abd2d43`, and VictoriaLogs v1.55.0 executable hash `e7eedf479c1c3bc31a015989961e2d8ac10cc8716dfa0f31e67c2406195244a9`. Its 2.237–2.322 million durable rows/s versus 2.897–3.058 million buffered rows/s does not establish parity. Use the linked evidence for the candidate and run-specific context, not these hashes as universal fixture identifiers.

## Reproduce on a managed Pod

1. Provision a disposable native Linux Pod with the requested CPU and memory resources, a local disk-backed scratch filesystem, and sufficient free space. Record the Pod image digest, node architecture, kernel, CPU quota and effective processor count, cgroup limits, filesystem and mount options. Record the actual values inside the Pod, not just the requested resources.
2. Stage the exact clean checkout, candidate and comparator binaries and fixture archives. Verify their SHA-256 hashes inside the Pod. Generate the fixture with the documented arguments and hash the output; use fresh directories for each paired run.
3. Run candidate and comparator sequentially under matched resource settings, writer count, input batches and query workload. Preserve commands, environment, logs, reports, counts and hashes. Check cleanup and repeat on the same host before drawing a local comparison.
4. For live capacity, provide an empty delegated cgroup v2 parent with memory and I/O controllers and the permissions described in the [runner instructions](../../bench/retained-history/README.md). A Pod without that delegation cannot produce the strict live capacity proof. The [segment-layout example](../../bench/segment-layout/README.md) records an actual arm64 Pod, ext4 scratch volume and command; its measurements are specific to that experiment.

A managed Pod is a reproducibility environment, not automatically equivalent to a native release runner or a cloud VM. Match architecture, CPU quota and processor settings, storage, memory, swap, fixture and cache policy when comparing local and cloud runs; otherwise report the differences and qualify the comparison. Do not extrapolate a local result to the cloud or another architecture without a corresponding run.

## Release verification

The [Linux release workflow](../../.github/workflows/linux-release.yml) checks the same candidate on native amd64 and arm64, builds a pinned binary per job, records its SHA-256 and `linux-release-v1` fixture, and publishes evidence even on failure. The workflow pins a separate gate checkout, checks producer identity and test events, validates reports and requires both native jobs to pass. Follow the [release verifier](../../verify/release/README.md), [Linux durability verifier](../../verify/linux/README.md), and [capacity runner](../../bench/retained-history/README.md) for prerequisites, commands and report contracts. The dictionary journey also builds its separately pinned baseline and records its hash; it is not a VictoriaLogs comparison.

A local test, skipped producer, partial report or a single architecture does not replace that gate. Preserve failed and unavailable measurements with their reasons. Report a ratio only when the numerator and denominator have matching workloads, units and measurement boundaries; if the comparator, fixture, binary hash, sample count or a required host result is missing, say the denominator or qualification is unavailable. A zero measurement is meaningful only where the producer explicitly permits it. Compare durable Bog acknowledgements with buffered comparator receipts as different durability contracts, and label both.
