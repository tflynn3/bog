# O1 journey

Run `run.sh` inside the pinned verifier image
`docker.io/library/bog-verifier@sha256:53cefb8c056cdf1e17a074b8c5768485bbb5efe79c07f127e7bceda0d9bc1d00`.
Supply either `SLIPWAY_REPOSITORY`, `SLIPWAY_CANDIDATE_BRANCH`, and
`SLIPWAY_CANDIDATE_COMMIT`, or `SLIPWAY_PARAM_REPOSITORY`,
`SLIPWAY_PARAM_BRANCH`, and `SLIPWAY_PARAM_COMMIT`. The commit must be a
full lowercase SHA-1. The managed verifier fetches and checks the candidate;
the wrapper selects only `bog/0.4/O1/J1` and returns its status.

The reported main verdict for `f35ca36d6606a1ad25a152aa7296084bb51c85a9`
was a rejection at Chromium navigation to `/` (`net::ERR_ABORTED`, suites=0).
The supplied diagnostic does not identify the binary or runner provenance.
On the shared `bog-linux` Linux x86_64 runner (Go 1.27.4), the managed
entrypoint and Chromium were unavailable, so that named verdict could not be
reproduced or replaced there. The `bog-linux verify` PR profile is a separate
gate and does not establish a Chromium journey verdict.

On that shared runner, the main baseline PR profile completed with 18 passed,
1 skipped, and 0 rejected; its candidate binary SHA-256 was
`9110e1874dcc4d48759b9487fc8c6e56ff00986bfd20a6432675d37c5dc43cb7`.
