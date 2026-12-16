#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
cd "$REPO_ROOT"

failed=0
for cmd in git docker java mvn node curl timeout; do
    require_cmd "$cmd" || failed=1
done
if ! find_python; then failed=1; fi
if (( failed )); then exit 1; fi

if ! docker info >/dev/null 2>&1; then
    error "Docker daemon is unavailable."
    exit 1
fi
if ! compose_version="$(docker compose version --short 2>/dev/null)" || [[ ! "$compose_version" =~ ^v?2\. ]]; then
    error "Docker Compose v2 is required."
    failed=1
fi
if ! java_version="$(java -version 2>&1)" || [[ ! "$java_version" =~ version[[:space:]]\"17([.\"]|$) ]]; then
    error "Java 17 is required."
    failed=1
fi
if ! env -u MSYS_NO_PATHCONV mvn --version >/dev/null 2>&1; then
    error "Maven could not run."
    failed=1
fi
if ! node_version="$(node --version 2>/dev/null)" || [[ ! "$node_version" =~ ^v([0-9]+)\. ]] || (( ${BASH_REMATCH[1]} < 20 )); then
    error "Node 20 or newer is required."
    failed=1
fi
if ! memory="$(docker info --format '{{.MemTotal}}')" || [[ ! "$memory" =~ ^[0-9]+$ ]]; then
    error "Could not determine Docker memory."
    failed=1
elif (( memory < 6 * 1024 * 1024 * 1024 )); then
    error "Docker memory is below 6 GiB."
    failed=1
elif (( memory < 8 * 1024 * 1024 * 1024 )); then
    warn "Docker memory is below the recommended 8 GiB."
fi

load_env
if ! "${PYTHON_CMD[@]}" scripts/lib/portcheck.py; then failed=1; fi
if (( failed )); then
    error "Preflight failed."
    exit 1
fi
log "Preflight passed."
