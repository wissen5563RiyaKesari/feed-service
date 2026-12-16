#!/usr/bin/env bash
set -euo pipefail

export MSYS_NO_PATHCONV=1
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export REPO_ROOT

log() { printf '%s\n' "$*"; }
warn() { printf 'WARNING: %s\n' "$*" >&2; }
error() { printf 'ERROR: %s\n' "$*" >&2; }
require_cmd() {
    if ! command -v "$1" >/dev/null 2>&1; then
        error "Required command not found: $1"
        return 1
    fi
}

find_python() {
    local candidate
    if command -v py >/dev/null 2>&1 && py -3 -c 'import sys; assert sys.version_info >= (3, 10)' >/dev/null 2>&1; then
        PYTHON_CMD=(py -3)
        return 0
    fi
    for candidate in python3 python; do
        if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c 'import sys; assert sys.version_info >= (3, 10)' >/dev/null 2>&1; then
            PYTHON_CMD=("$candidate")
            return 0
        fi
    done
    error "A working Python 3.10 or newer is required."
    return 1
}

find_project_python() {
    if [[ -x "$REPO_ROOT/scorer/.venv/Scripts/python.exe" ]]; then
        PROJECT_PYTHON=("$REPO_ROOT/scorer/.venv/Scripts/python.exe")
    elif [[ -x "$REPO_ROOT/scorer/.venv/bin/python" ]]; then
        PROJECT_PYTHON=("$REPO_ROOT/scorer/.venv/bin/python")
    else
        error "Project Python environment not found; run scripts/setup-python.sh."
        return 1
    fi
}

load_env() {
    if [[ -f "$REPO_ROOT/docker/.env" ]]; then
        set -a
        # This project-owned file uses shell-compatible KEY=VALUE entries.
        source "$REPO_ROOT/docker/.env"
        set +a
    fi
}

compose() {
    (
        cd "$REPO_ROOT"
        local -a files=(-f docker/docker-compose.yml)
        if [[ "${STACK_ENGINE:-oracle}" == postgres || "${STACK_ENGINE:-oracle}" == all ]]; then
            files+=(-f docker/docker-compose.postgres.yml)
        fi
        if [[ "${STACK_ENGINE:-oracle}" == all ]]; then
            docker compose --project-name sentinel --env-file docker/.env "${files[@]}" --profile disabled "$@"
        else
            docker compose --project-name sentinel --env-file docker/.env "${files[@]}" "$@"
        fi
    )
}

verify_reset_volumes() {
    local volumes owned_volumes volume
    if ! volumes="$(docker volume ls --format '{{.Name}}')"; then
        error "Cannot inspect Docker volumes; reset aborted."
        return 1
    fi
    if ! owned_volumes="$(docker volume ls --filter label=com.docker.compose.project=sentinel --format '{{.Name}}')"; then
        error "Cannot inspect volume ownership; reset aborted."
        return 1
    fi
    for volume in sentinel-kafka-data sentinel-oracle-data sentinel-postgres-data; do
        if printf '%s\n' "$volumes" | grep -Fxq "$volume" &&
            ! printf '%s\n' "$owned_volumes" | grep -Fxq "$volume"; then
            error "$volume is not owned by the sentinel Compose project; reset aborted."
            return 1
        fi
    done
}
