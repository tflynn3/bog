# Bog 1.10 O1 journeys

Run `run.sh` in the frozen Bog 1.10 acceptance image
`docker.io/library/bog-verifier@sha256:666590be879a4de3c6e365cd1f627fe9034be6176607fc5199d2550471241091`.
The launcher defaults to `/verifier/verify.sh`. Set `BOG_VERIFIER_ENTRYPOINT`
when the supplied verifier entrypoint is at another path.
Supply either `SLIPWAY_REPOSITORY`, `SLIPWAY_CANDIDATE_BRANCH`, and
`SLIPWAY_CANDIDATE_COMMIT`, or `SLIPWAY_PARAM_REPOSITORY`,
`SLIPWAY_PARAM_BRANCH`, and `SLIPWAY_PARAM_COMMIT`. If any managed lease
input is set, supply all three managed lease inputs. The commit must be a
full lowercase SHA-1. The managed verifier fetches and checks the candidate.
The wrapper defaults to `bog/1.10/O1/J1,bog/1.10/O1/J2` and returns the
verifier's status. Set `SLIPWAY_PARAM_JOURNEYS` to `bog/1.10/O1/J1`,
`bog/1.10/O1/J2`, or a comma-separated list supported by the supplied
verifier to select specific journeys. The 1.10 journeys use
the default Linux listener with `BOG_CAPACITY_CONTROL` unset. J1 checks
retirement, isolation between walks, and exact query results after restart.
J2 fills all 64 capture slots and checks that one retirement admits one
replacement walk and a repeated request leaves all slots occupied. Both
require clean SIGTERM shutdown.

The 1.10 contract requires HTTP 400 with `invalid cursor\n` for a
`DELETE /query` without a cursor, including when `start` and `end` are
present. Update `rejection_suite` in `bog-verifiers/verify.py` to move the
bounds-only DELETE out of the unsupported-method table and check its exact
status and body. The PR gate needs a verifier revision with that check.

The prior Bog 1.9 verifier image was
`docker.io/library/bog-verifier@sha256:ad471fa4bdb5b543d7b2c50a1ca297228ca04c8b701c7155bf6dba6b3f4423e4`.
Its J1 checked startup diagnostics for an existing WAL without owner write
access after a clean shutdown. Its J2 checked diagnostics for an existing
commit marker without owner read access after a crash. Both verified exact
query results after the operator restored access.

The prior Bog 1.8 verifier image was
`docker.io/library/bog-verifier@sha256:0152933f52ffdecf05eae950b4e7b1b30e4945d3121ce36b2f416f137a365057`.

## Bog 0.4 managed qualification

WorkflowRun `kagent/bog-journeys-check-o1-5b1acede-repin`
(`489ef9fd-9d23-44bd-ac8b-2b11bd5b44ec`) passed `bog/0.4/O1/J1` in
1.5 seconds on Linux arm64 against `main@5b1acede16d72021da74f9d1542897fb1c4c1fa6`.
The job was `workflow-489ef9fd-9d23-44bd-ac8b-2b11bd5b44ec-verify-0-1`.
Its pod reported image digest
`sha256:332474a45c05dec20c6130052ab6f538c851e6e5fd56138fcaef48f765c27238`,
and its verifier report recorded
Bog binary SHA-256 `b00a61cf7a35737b7dcf7f4ac868f29c3cc5e2eaf31d722cb801a7af2a3f61da`.

Verifier revision `45f61a46c079a7368f61bf40610835dd25617590` removed
`--disable-crashpad-for-testing` from the Chromium launch arguments. The
managed journey exercised restart recovery, UTC bounds, case-sensitive literal
filtering, literal rendering of timestamps and raw lines, stable pagination
at 140 bytes across an acknowledged append, a fresh search that saw the new
row, and an empty result. [Managed PASS record in #150](https://github.com/tflynn3/bog/issues/150#issuecomment-7245899767)

## Bog 0.4 frozen image rejection

On 2026-11-28, the pinned Slipway verifier ran `bog/0.4/O1/J1` against
`main` at `f35ca36d6606a1ad25a152aa7296084bb51c85a9` from
`https://github.com/tflynn3/bog.git`. It recorded **Rejected** at Chromium
navigation to `GET /` with `net::ERR_ABORTED` and zero completed suites.

The `kagent` WorkflowRun `bog-journeys-check-o1-f35ca36d-5977` records the
candidate inputs, verdict, and job
`workflow-a3f53c0e-7c27-42d0-a795-2d927d661f91-verify-0-1`
(UID `ef7ebf31-8350-4f09-84ee-0812d5df162f`). Kubernetes events identify
the Linux arm64 `slipway-e2e-control-plane` node and the original pinned image
`sha256:53cefb8c056cdf1e17a074b8c5768485bbb5efe79c07f127e7bceda0d9bc1d00`.
Slipway froze the verifier from source revision
`b21bc3b389f2c4c84ee5fae0eb69dacec4e219cf` in WorkflowRun
`bog-journeys-0-4-a1-4750`.

Replaying the pinned verifier source's `verify.sh` through `run.sh` on
`bog-linux-01` reproduced **Rejected** for `bog/0.4/O1/J1` with exit status 1
on both the reported SHA and current `main` at
`d3e536cb632d8ce81e6c87758dce9496422b36e5`. This replay used Linux x86_64,
kernel 6.1.0-44-cloud-amd64, Go 1.27.4, and Debian Chromium 156.0.8078.108.
The verifier's `BOG_RESULT` reports these candidate binary SHA-256 values.

| Main revision | Managed replay binary SHA-256 |
| --- | --- |
| `f35ca36d6606a1ad25a152aa7296084bb51c85a9` | `05812472865f6783e4f8020c1aa8e1ea2b72640d8a6cd146b5e85f91c104c621` |
| `d3e536cb632d8ce81e6c87758dce9496422b36e5` | `1adeb05050ebb78f28b6e141345f2ba440fde7685dc6c30016c779fe279441c2` |

A socket and DevTools pipe trace on `d3e536c` showed the seed ingest returning
204 and the restarted server returning 200 on `GET /healthz`. The verifier
then created an `about:blank` target, attached to it, and sent `Page.navigate`
with the correct loopback `http://127.0.0.1:<port>/` URL. Chromium replied
with `net::ERR_ABORTED` and `isDownload: false` before making a TCP connection
to Bog. The managed rejection occurs before Bog receives the navigation.

A separate Chromium probe on the same runner used the exact verifier-built
`d3e536c` binary, confirmed by the SHA-256 above and clean VCS build metadata.
The probe attached to Chromium's existing page over a loopback DevTools
WebSocket. After SIGTERM and restart on the same directory, `GET /` served
`200 text/html` and Chromium opened the search form. With the 140-byte cap,
the first page matched the inclusive UTC start, exclusive UTC end, and
case-sensitive `ERR` filter, and rendered the complete raw line literally.
After an acknowledged overlapping append, the outstanding cursor returned
only `req=7` and ended. A fresh cursor returned `req=7` followed by `req=8`.
The absent filter showed `No results` with zero rows. Both Bog processes
exited zero and were reaped after SIGTERM.
