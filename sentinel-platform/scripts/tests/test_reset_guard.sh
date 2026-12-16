#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
temp_dir="$(mktemp -d)"
trap 'rm -f "$temp_dir/docker"; rmdir "$temp_dir"' EXIT
cat > "$temp_dir/docker" <<'STUB'
#!/usr/bin/env bash
if [[ "$1 $2" == "volume ls" ]]; then
    if [[ "${3:-}" != "--filter" || "${TEST_OWNED:-}" == 1 ]]; then
        printf '%s\n' sentinel-kafka-data
    fi
    exit 0
fi
if [[ "$1" == compose && "${TEST_OWNED:-}" == 1 ]]; then
    printf 'Verified compose teardown reached\n' >&2
    exit 90
fi
printf 'Unexpected Docker command: %s\n' "$*" >&2
exit 90
STUB
chmod +x "$temp_dir/docker"
status=0
output="$(PATH="$temp_dir:$PATH" bash "$root/scripts/reset.sh" --confirm 2>&1)" || status=$?
if [[ "$status" != 1 || "$output" != *"not owned by the sentinel Compose project"* ]]; then
    printf 'Reset ownership guard failed: status=%s %s\n' "$status" "$output" >&2
    exit 1
fi
status=0
output="$(TEST_OWNED=1 PATH="$temp_dir:$PATH" bash "$root/scripts/reset.sh" --confirm 2>&1)" || status=$?
if [[ "$status" != 90 || "$output" != *"Verified compose teardown reached"* ]]; then
    printf 'Owned volume was unexpectedly rejected: status=%s %s\n' "$status" "$output" >&2
    exit 1
fi
printf 'Reset ownership guard passed.\n'
