#!/bin/sh
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp -d) || exit 1
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
cat > "$tmp/verifier" <<'RUNNER'
#!/bin/sh
[ "$SLIPWAY_PARAM_MODE" = journeys ] &&
  [ "$SLIPWAY_PARAM_JOURNEYS" = "${EXPECTED_JOURNEYS:-bog/1.10/O1/J1,bog/1.10/O1/J2}" ] || exit 99
[ "$SLIPWAY_PARAM_REPOSITORY" = repo ] && [ "$SLIPWAY_PARAM_BRANCH" = main ] &&
  [ "$SLIPWAY_PARAM_COMMIT" = 0123456789012345678901234567890123456789 ] || exit 98
exit 37
RUNNER
chmod +x "$tmp/verifier"
sha=0123456789012345678901234567890123456789
expect_status() {
  expected=$1
  shift
  status=0
  env -i PATH="$PATH" BOG_VERIFIER_ENTRYPOINT="$tmp/verifier" "$@" ./run.sh || status=$?
  [ "$status" -eq "$expected" ] || { printf 'expected status %s, got %s\n' "$expected" "$status" >&2; exit 1; }
}
expect_status 37 SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$sha" \
  SLIPWAY_PARAM_MODE=full
expect_status 37 SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$sha" \
  SLIPWAY_PARAM_JOURNEYS=
expect_status 37 SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$sha" \
  SLIPWAY_PARAM_MODE=full SLIPWAY_PARAM_JOURNEYS=bog/0.4/O1/J1 EXPECTED_JOURNEYS=bog/0.4/O1/J1
for journeys in bog/1.10/O1/J1 bog/1.10/O1/J2 bog/1.10/O1/J1,bog/1.10/O1/J2; do
  expect_status 37 SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$sha" \
    SLIPWAY_PARAM_JOURNEYS="$journeys" EXPECTED_JOURNEYS="$journeys"
done
expect_status 37 SLIPWAY_REPOSITORY=repo SLIPWAY_CANDIDATE_BRANCH=main SLIPWAY_CANDIDATE_COMMIT="$sha" \
  SLIPWAY_PARAM_REPOSITORY=other SLIPWAY_PARAM_BRANCH=other SLIPWAY_PARAM_COMMIT=invalid
expect_status 2 SLIPWAY_REPOSITORY=other \
  SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$sha"
for commit in '' abc "${sha}0" 012345678901234567890123456789012345678A; do
  expect_status 2 SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$commit"
done
status=0
output=$(env -i PATH="$PATH" BOG_VERIFIER_ENTRYPOINT="$tmp/missing" ./run.sh 2>&1) || status=$?
[ "$status" -eq 2 ] || exit 1
case "$output" in
  *BOG_VERIFIER_ENTRYPOINT*release-supplied*bog/1.10/O1/J1*bog/1.10/O1/J2*) ;;
  *) printf 'unexpected launcher usage message: %s\n' "$output" >&2; exit 1 ;;
esac
