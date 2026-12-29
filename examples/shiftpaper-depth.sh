#!/usr/bin/env bash
# Adapter for kldctl pregame --depth-tool. Requires an installed shiftpaper model.
set -euo pipefail
if [[ $# -ne 2 ]]; then
    printf 'Usage: %s SOURCE OUTPUT_DEPTH_PNG\n' "$0" >&2
    exit 2
fi
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
shiftpaper bake "$1" --out "$work" >&2
mapfile -d '' maps < <(find "$work" -type f -name '*.depth16.png' -print0)
if [[ ${#maps[@]} -ne 1 ]]; then
    printf 'Expected one shiftpaper depth map, found %s\n' "${#maps[@]}" >&2
    exit 1
fi
cp -- "${maps[0]}" "$2"
