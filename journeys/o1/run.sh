#!/bin/sh
# Run the host-provided frozen journey gate against the current candidate.
set -eu
cd "$(dirname "$0")/../.."
exec bog-linux verify
