#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
if [[ "$#" != 1 || "$1" != "--confirm" ]]; then
    error "This deletes every Mailpit message. Run mail-clear.sh --confirm to approve."
    exit 2
fi
load_env
curl --connect-timeout 5 --max-time 30 --fail --silent --show-error \
    -X DELETE "http://127.0.0.1:${MAILPIT_UI_PORT}/api/v1/messages"
printf 'Mailpit messages cleared.\n'
