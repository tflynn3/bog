#!/bin/sh
# Run bog/1.10/O1/J1 and bog/1.10/O1/J2 with the release-supplied verifier.
set -eu

fail() { printf 'O1 journey: %s\n' "$1" >&2; exit 2; }
runner=${BOG_VERIFIER_ENTRYPOINT:-/verifier/verify.sh}
[ -x "$runner" ] || fail "verifier entrypoint unavailable at $runner. Set BOG_VERIFIER_ENTRYPOINT to the release-supplied runner for bog/1.10/O1/J1 and bog/1.10/O1/J2."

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
export SLIPWAY_PARAM_MODE=journeys
export SLIPWAY_PARAM_JOURNEYS=${SLIPWAY_PARAM_JOURNEYS:-bog/1.10/O1/J1,bog/1.10/O1/J2}
exec "$runner"
