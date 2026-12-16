#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
cd "$REPO_ROOT"

check_only=false
if [[ "${1:-}" == "--check" && $# -eq 1 ]]; then
    check_only=true
elif [[ $# -ne 0 ]]; then
    printf 'Usage: %s [--check]\n' "$0" >&2
    exit 2
fi

env_file="$REPO_ROOT/docker/.env"
properties="$REPO_ROOT/tests/support/src/main/resources/sentinel-images.properties"

if [[ ! -f "$env_file" ]]; then
    printf 'ERROR: %s does not exist\n' "$env_file" >&2
    exit 1
fi

declare -A env
while IFS='=' read -r key value; do
    [[ -z "$key" || "$key" == \#* ]] && continue
    env["$key"]="$value"
done < "$env_file"

for key in KAFKA_IMAGE ORACLE_IMAGE ORACLE_TC_IMAGE POSTGRES_IMAGE MAILPIT_IMAGE; do
    if [[ -z "${env[$key]:-}" ]]; then
        printf 'ERROR: missing %s in docker/.env\n' "$key" >&2
        exit 1
    fi
done

oracle_version() {
    local image="$1"
    [[ "$image" =~ oracle-free:([^-]+) ]] && printf '%s' "${BASH_REMATCH[1]}"
}

local_version="$(oracle_version "${env[ORACLE_IMAGE]}")"
tc_version="$(oracle_version "${env[ORACLE_TC_IMAGE]}")"
if [[ -z "$local_version" || -z "$tc_version" || "$local_version" != "$tc_version" ]]; then
    printf 'ERROR: Oracle image versions differ: ORACLE_IMAGE=%s ORACLE_TC_IMAGE=%s\n' \
        "${env[ORACLE_IMAGE]}" "${env[ORACLE_TC_IMAGE]}" >&2
    exit 1
fi

new_content=$(printf 'kafka.image=%s\noracle.image=%s\noracle.tc.image=%s\npostgres.image=%s\nmailpit.image=%s\n' \
    "${env[KAFKA_IMAGE]}" "${env[ORACLE_IMAGE]}" "${env[ORACLE_TC_IMAGE]}" \
    "${env[POSTGRES_IMAGE]}" "${env[MAILPIT_IMAGE]}")

if [[ "$check_only" == true ]]; then
    if [[ ! -f "$properties" ]]; then
        printf 'ERROR: generated properties drift: %s is missing\n' "$properties" >&2
        exit 1
    fi
    old_content="$(cat "$properties")"
    if [[ "$old_content" != "$new_content" ]]; then
        printf 'ERROR: generated properties drift for %s\n' "$properties" >&2
        exit 1
    fi
    printf 'Image properties match docker/.env\n'
    exit 0
fi

mkdir -p "$(dirname "$properties")"
printf '%s' "$new_content" > "$properties"
