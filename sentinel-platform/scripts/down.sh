#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
if (( $# )); then error "Usage: down.sh"; exit 2; fi
STACK_ENGINE=all compose down
