#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
expect_usage_error() {
    local status=0
    "$@" >/dev/null 2>&1 || status=$?
    if [[ "$status" != 2 ]]; then
        printf 'Expected usage error, got %s: %s\n' "$status" "$*" >&2
        exit 1
    fi
}
expect_usage_error bash "$root/scripts/reset.sh"
expect_usage_error bash "$root/scripts/reset.sh" --confirm --bad
expect_usage_error bash "$root/scripts/up.sh" --timeout 0
expect_usage_error bash "$root/scripts/up.sh" --unknown
expect_usage_error bash "$root/scripts/wait-for-stack.sh" --engine bad
expect_usage_error bash "$root/scripts/wait-for-stack.sh" --timeout
expect_usage_error sh "$root/docker/init/topics.sh" .bad
printf 'Argument tests passed.\n'
