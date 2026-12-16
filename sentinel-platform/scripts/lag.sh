#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
cd "$REPO_ROOT"
find_project_python
"${PROJECT_PYTHON[@]}" scripts/lib/lag.py "$@"
