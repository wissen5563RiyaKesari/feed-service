#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
if [[ "${1:-}" != "--confirm" ]]; then
    error "Reset deletes all Sentinel Kafka and database volumes. Pass --confirm to approve."
    exit 2
fi
shift
for arg in "$@"; do
    if [[ "$arg" != "--postgres" ]]; then error "Usage: reset.sh --confirm [--postgres]"; exit 2; fi
done
verify_reset_volumes
STACK_ENGINE=all compose down --volumes
"$REPO_ROOT/scripts/up.sh" "$@"
