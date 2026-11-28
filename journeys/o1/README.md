# O1 journey

Run `run.sh` inside the pinned verifier image
`docker.io/library/bog-verifier@sha256:53cefb8c056cdf1e17a074b8c5768485bbb5efe79c07f127e7bceda0d9bc1d00`.
Supply either `SLIPWAY_REPOSITORY`, `SLIPWAY_CANDIDATE_BRANCH`, and
`SLIPWAY_CANDIDATE_COMMIT`, or `SLIPWAY_PARAM_REPOSITORY`,
`SLIPWAY_PARAM_BRANCH`, and `SLIPWAY_PARAM_COMMIT`. The commit must be a
full lowercase SHA-1. The managed verifier fetches and checks the candidate;
the wrapper selects only `bog/0.4/O1/J1` and returns its status.

## Main baseline

On 2026-11-28, the pinned Slipway verifier ran `bog/0.4/O1/J1` against
`main` at `f35ca36d6606a1ad25a152aa7296084bb51c85a9` from
`https://github.com/tflynn3/bog.git`. It recorded **Rejected** at Chromium
navigation to `GET /` with `net::ERR_ABORTED` and zero completed suites.

The `kagent` WorkflowRun `bog-journeys-check-o1-f35ca36d-5977` records the
candidate inputs, verdict, verifier image digest above, and job
`workflow-a3f53c0e-7c27-42d0-a795-2d927d661f91-verify-0-1`
(UID `ef7ebf31-8350-4f09-84ee-0812d5df162f`). Kubernetes events place the
verifier pod on the Linux arm64 `slipway-e2e-control-plane` node and
confirm the image digest. Slipway froze the verifier from source revision
`b21bc3b389f2c4c84ee5fae0eb69dacec4e219cf` in WorkflowRun
`bog-journeys-0-4-a1-4750`.

Replaying that verifier source's `verify.sh` through `run.sh` on
`bog-linux-01` (Linux x86_64, kernel 6.1.0-44-cloud-amd64, Go 1.27.4,
Chromium 156.0.8078.108) reproduced **Rejected** with the same navigation
error and exit status 1. The `BOG_RESULT` identifies the tested main SHA
above and binary SHA-256
`05812472865f6783e4f8020c1aa8e1ea2b72640d8a6cd146b5e85f91c104c621`.

An independent Chromium run on the same shared runner passed the full O1/J1
fixture against a clean, VCS-stamped build of the same main SHA (binary
SHA-256 `9110e1874dcc4d48759b9487fc8c6e56ff00986bfd20a6432675d37c5dc43cb7`).
After SIGTERM and restart on the same data directory, `GET /` returned
`200 text/html` and Chromium loaded the search form. With a 140-byte response
cap, the first page matched the inclusive start and exclusive end bounds,
matched `ERR` case-sensitively, and displayed the markup, quotes, and accented
character as literal text. The outstanding cursor excluded the overlapping
append, a fresh cursor included both tied rows in append order, and the
absent filter showed `No results` with zero rows.
