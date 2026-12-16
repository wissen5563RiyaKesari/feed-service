#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$root/scripts/lib/common.sh"

docker() {
    [[ "$PWD" == "$REPO_ROOT" ]]
    [[ "$MSYS_NO_PATHCONV" == 1 ]]
    [[ "$*" == "$expected" ]]
}

expected="compose --project-name sentinel --env-file docker/.env -f docker/docker-compose.yml config"
(cd / && compose config)
expected="compose --project-name sentinel --env-file docker/.env -f docker/docker-compose.yml -f docker/docker-compose.postgres.yml config"
(cd / && STACK_ENGINE=postgres compose config)
expected="compose --project-name sentinel --env-file docker/.env -f docker/docker-compose.yml -f docker/docker-compose.postgres.yml --profile disabled down"
(cd / && STACK_ENGINE=all compose down)
find_python
"${PYTHON_CMD[@]}" -c 'import sys; assert sys.version_info >= (3, 10)'
require_cmd git
printf 'common.sh tests passed.\n'
