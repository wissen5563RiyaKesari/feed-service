#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../scripts/lib/common.sh"
cd "$REPO_ROOT"
find_project_python
"${PROJECT_PYTHON[@]}" scorer/run_acceptance.py "$@"
