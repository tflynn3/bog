#!/bin/sh
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp -d) || exit 1
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
cat > "$tmp/verifier" <<'RUNNER'
#!/bin/sh
[ "$SLIPWAY_PARAM_MODE" = journeys ] && [ "$SLIPWAY_PARAM_JOURNEYS" = bog/0.4/O1/J1 ] || exit 99
exit 37
RUNNER
chmod +x "$tmp/verifier"
sha=0123456789012345678901234567890123456789
status=0
env -i PATH="$PATH" BOG_VERIFIER_ENTRYPOINT="$tmp/verifier" SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$sha" ./run.sh || status=$?
[ "$status" -eq 37 ] || { printf 'expected verifier status 37, got %s\n' "$status" >&2; exit 1; }
for commit in '' abc 012345678901234567890123456789012345678G; do
  status=0
  env -i PATH="$PATH" BOG_VERIFIER_ENTRYPOINT="$tmp/verifier" SLIPWAY_PARAM_REPOSITORY=repo SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT="$commit" ./run.sh >/dev/null 2>&1 || status=$?
  [ "$status" -eq 2 ] || { printf 'invalid SHA accepted: %s\n' "$commit" >&2; exit 1; }
done
status=0
env -i PATH="$PATH" BOG_VERIFIER_ENTRYPOINT="$tmp/missing" ./run.sh >/dev/null 2>&1 || status=$?
[ "$status" -eq 2 ] || exit 1
