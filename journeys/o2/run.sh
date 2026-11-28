#!/bin/sh
set -eu

case "$(uname -s)" in
  Linux) ;;
  *) echo 'O2 diagnostic requires Linux. Use bog-linux on macOS.' >&2; exit 2 ;;
esac

source_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch" || exit 1' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

# Build the probe explicitly and keep the caller's working directory for paths.
go -C "$source_dir/_probe" build -o "$scratch/o2" .
"$scratch/o2" "$@" &
pid=$!
# The diagnostic handles TERM and reaps its own children before the wrapper exits.
trap 'kill -TERM "$pid" 2>/dev/null || :; wait "$pid" || :; exit 130' INT
trap 'kill -TERM "$pid" 2>/dev/null || :; wait "$pid" || :; exit 143' TERM HUP
wait "$pid"
