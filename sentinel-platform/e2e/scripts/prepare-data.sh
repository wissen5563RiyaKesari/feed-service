#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

if [[ "${1:-}" == "--help" && $# -eq 1 ]]; then
    printf 'Usage: %s --confirm\n' "$0"
    printf 'Destructively reset Sentinel state, publish the pack, then wait for consumer lag zero.\n'
    printf 'Stop services before reset; configure POST_RESET_CMD to restart consumers if needed.\n'
    exit 0
fi
if [[ "${1:-}" != "--confirm" || $# -ne 1 ]]; then
    printf 'ERROR: pass --confirm to reset Sentinel test data; use --help for details.\n' >&2
    exit 2
fi
if [[ ! "${LAG_TIMEOUT_SEC:-60}" =~ ^[1-9][0-9]*$ ]]; then
    printf 'ERROR: LAG_TIMEOUT_SEC must be a positive integer.\n' >&2
    exit 2
fi

"$root/scripts/reset-fast.sh" --confirm
"$root/scripts/publish-all.sh"
"$root/scripts/lag.sh" --wait-zero --timeout "${LAG_TIMEOUT_SEC:-60}"
