# O2 browser live-tail diagnostic

Run this developer probe on Linux with Go 1.27 or later and a native Chromium
build with its runtime libraries. From a clean Bog candidate checkout, build
once with VCS stamping. The probe verifies the requested revision against the
binary's build metadata and prints the SHA-256 of the private copy it executes.

```sh
sha=$(git rev-parse HEAD)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
CGO_ENABLED=0 go build -buildvcs=true -o "$work/bog" ./cmd/bog
journeys/o2/run.sh -candidate "$sha" -bog "$work/bog" -chromium chromium
```

On the macOS development host, run the Linux build and probe together via
`bog-linux run --`, using the path to native Chromium on that runner. The
probe uses a fresh loopback listener, private data directory, writable browser
profile, and private DevTools pipe. Chromium connects directly to the Bog HTTP
origin only. Launches allow 10 seconds and each HTTP or browser step allows
5 seconds. Shutdown and cleanup are bounded and reap the children. A failed
stage prints the last 24 KiB of each available stderr log before removing the
workspace.

The HTTP page check precedes Chromium navigation. After a pre-existing row is
seeded, the probe clicks **Live tail** and checks that the new stream starts
empty. It compares timestamps and raw text in append order after duplicate
rows, a rejected batch, and an older accepted row. An extra row covers literal
HTML, Unicode, quotes, and surrounding whitespace. The same page must show
**Disconnected** with its rows intact after Bog receives SIGTERM and exits zero.

## Local replay

On the Linux amd64 runner, a clean Go 1.27.4 build of
`5b1acede16d72021da74f9d1542897fb1c4c1fa6` produced binary SHA-256
`740a0fe06485aa663c80b93d74cd4bdd567aeb147af92c0e9c8af112227e9969`.
On 2026-11-28, a synchronous `bog-linux run --` with Debian Chromium
156.0.8078.108 passed every stage, from HTTP health through browser
Disconnected.

A second run used the same Bog binary and Chromium with the frozen
verifier's `--disable-crashpad-for-testing` switch injected at launch.
The HTTP page check still passed. Chromium navigation failed with
`net::ERR_ABORTED`, and the captured stderr showed an FD ownership
violation and network-service crashes. The probe exited 1 and both
replays cleaned up their processes and temporary files.

The reproduced failure is in the Chromium launch in
`journeys/0.4/support.py` of the independent verifier. Remove the switch
there and repin the managed verifier image for a new managed journey result.
