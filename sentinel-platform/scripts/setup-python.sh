#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
cd "$REPO_ROOT"
find_python
if [[ ! -f scorer/.venv/pyvenv.cfg ]]; then
    "${PYTHON_CMD[@]}" -m venv scorer/.venv
fi
find_project_python
"${PROJECT_PYTHON[@]}" -m pip install -r scorer/requirements.txt
"${PROJECT_PYTHON[@]}" -m pip freeze
