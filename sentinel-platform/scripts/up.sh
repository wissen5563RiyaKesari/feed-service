#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
load_env
STACK_ENGINE=oracle
timeout="${STACK_WAIT_TIMEOUT_SEC}"
while (( $# )); do
    case "$1" in
        --postgres) STACK_ENGINE=postgres; shift ;;
        --timeout)
            if (( $# < 2 )); then error "--timeout requires seconds"; exit 2; fi
            timeout="$2"; shift 2 ;;
        *) error "Usage: up.sh [--postgres] [--timeout SECONDS]"; exit 2 ;;
    esac
done
if [[ ! "$timeout" =~ ^[1-9][0-9]*$ ]]; then error "Timeout must be a positive integer."; exit 2; fi
export STACK_ENGINE
if [[ "$STACK_ENGINE" == postgres ]]; then other=sentinel-oracle; else other=sentinel-postgres; fi
if docker inspect "$other" >/dev/null 2>&1; then
    error "$other exists; run scripts/down.sh before switching database engines."
    exit 1
fi
"$REPO_ROOT/scripts/doctor.sh"
compose up -d
"$REPO_ROOT/scripts/wait-for-stack.sh" --engine "$STACK_ENGINE" --timeout "$timeout"
