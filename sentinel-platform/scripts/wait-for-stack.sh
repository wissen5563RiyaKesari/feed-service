#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
load_env
engine=oracle
timeout="$STACK_WAIT_TIMEOUT_SEC"
while (( $# )); do
    case "$1" in
        --engine) if (( $# < 2 )); then error "Missing engine"; exit 2; fi; engine="$2"; shift 2 ;;
        --timeout) if (( $# < 2 )); then error "Missing timeout"; exit 2; fi; timeout="$2"; shift 2 ;;
        *) error "Usage: wait-for-stack.sh [--engine oracle|postgres] [--timeout SECONDS]"; exit 2 ;;
    esac
done
if [[ ! "$engine" =~ ^(oracle|postgres)$ || ! "$timeout" =~ ^[1-9][0-9]*$ ]]; then
    error "Invalid engine or timeout."
    exit 2
fi
if [[ "${SENTINEL_WAIT_INNER:-0}" != 1 ]]; then
    require_cmd timeout
    status=0
    SENTINEL_WAIT_INNER=1 timeout --kill-after=5 "$timeout" bash "${BASH_SOURCE[0]}" --engine "$engine" --timeout "$timeout" || status=$?
    if (( status == 124 || status == 137 )); then
        error "Stack readiness timed out after $timeout seconds."
        exit 1
    fi
    exit "$status"
fi

check_broker() {
    docker exec sentinel-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1
}
check_topics() {
    local topic description
    description="$(docker exec sentinel-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe 2>/dev/null)" || return 1
    for topic in sentinel.feed.sign sentinel.feed.alert sentinel.feed.breach sentinel.feed.retry sentinel.feed.dlq; do
        printf '%s\n' "$description" | awk -v topic="$topic" -v partitions="$TOPIC_PARTITIONS" '
            $1 == "Topic:" && $2 == topic {
                for (i = 1; i < NF; i++) {
                    if ($i == "PartitionCount:" && $(i + 1) == partitions) found = 1
                }
            }
            END { exit !found }
        ' || return 1
    done
}
check_init() {
    [[ "$(docker inspect --format '{{.State.Status}}:{{.State.ExitCode}}' sentinel-kafka-init 2>/dev/null)" == "exited:0" ]]
}
check_db() {
    if [[ "$engine" == postgres ]]; then
        docker exec -e "PGPASSWORD=$DB_APP_PASSWORD" sentinel-postgres psql -h 127.0.0.1 -U "$DB_APP_USER" -d sentinel -tAc 'SELECT 1' 2>/dev/null | grep -qx 1
    else
        printf 'whenever sqlerror exit failure\nselect 1 from dual;\nexit\n' |
            docker exec -i sentinel-oracle sqlplus -L -s "$DB_APP_USER/$DB_APP_PASSWORD@//localhost:1521/FREEPDB1" >/dev/null 2>&1
    fi
}
check_mailpit() { curl --connect-timeout 2 --max-time 3 -fsS "http://127.0.0.1:${MAILPIT_UI_PORT}/api/v1/info" >/dev/null 2>&1; }
check_ui() { curl --connect-timeout 2 --max-time 3 -fsS "http://127.0.0.1:${KAFKA_UI_PORT}/api/clusters" >/dev/null 2>&1; }

deadline=$((SECONDS + timeout))
while :; do
    failed=0
    for check in broker topics init db mailpit ui; do
        if "check_$check"; then log "OK $check"; else log "WAIT $check"; failed=1; fi
    done
    if (( ! failed )); then log "Stack ready."; exit 0; fi
    if (( SECONDS >= deadline )); then error "Stack readiness timed out after $timeout seconds."; exit 1; fi
    sleep 5
done
