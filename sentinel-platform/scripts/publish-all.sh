#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
cd "$REPO_ROOT"
load_env
find_project_python
"${PROJECT_PYTHON[@]}" scripts/lib/kafka_tools.py publish --bootstrap "127.0.0.1:$KAFKA_HOST_PORT" --rate "$PUBLISH_RATE" "$@"
