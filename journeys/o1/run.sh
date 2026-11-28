#!/bin/sh
# Run inside the pinned bog-verifier image with an explicitly identified candidate.
# Release blocker for O1 and O2: remove --disable-crashpad-for-testing from
# Browser.__enter__ in the frozen verifier's journeys/0.4/support.py and repin
# the image. On Chromium 156 the flag crashes the network service before GET /.
set -eu

fail() { printf 'O1 journey: %s\n' "$1" >&2; exit 2; }
runner=${BOG_VERIFIER_ENTRYPOINT:-/verifier/verify.sh}
[ -x "$runner" ] || fail "managed verifier entrypoint unavailable: $runner"

# Accept either the managed lease inputs or the general verifier parameters,
# but never let the verifier silently choose its default repository or branch.
if [ -n "${SLIPWAY_REPOSITORY:-}${SLIPWAY_CANDIDATE_BRANCH:-}${SLIPWAY_CANDIDATE_COMMIT:-}" ]; then
  repository=${SLIPWAY_REPOSITORY:-}
  branch=${SLIPWAY_CANDIDATE_BRANCH:-}
  commit=${SLIPWAY_CANDIDATE_COMMIT:-}
else
  repository=${SLIPWAY_PARAM_REPOSITORY:-}
  branch=${SLIPWAY_PARAM_BRANCH:-}
  commit=${SLIPWAY_PARAM_COMMIT:-}
fi
[ -n "$repository" ] && [ -n "$branch" ] && [ -n "$commit" ] || fail 'repository, branch, and full candidate SHA are required'
case "$commit" in *[!0-9a-f]*) fail 'candidate SHA must be 40 lowercase hexadecimal characters';; esac
[ "${#commit}" -eq 40 ] || fail 'candidate SHA must be 40 lowercase hexadecimal characters'

SLIPWAY_PARAM_REPOSITORY=$repository
SLIPWAY_PARAM_BRANCH=$branch
SLIPWAY_PARAM_COMMIT=$commit
export SLIPWAY_PARAM_REPOSITORY SLIPWAY_PARAM_BRANCH SLIPWAY_PARAM_COMMIT
export SLIPWAY_PARAM_MODE=journeys SLIPWAY_PARAM_JOURNEYS=bog/0.4/O1/J1
exec "$runner"
