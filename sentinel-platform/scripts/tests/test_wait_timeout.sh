#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
temp_dir="$(mktemp -d)"
trap 'rm -f "$temp_dir/docker"; rmdir "$temp_dir"' EXIT
cat > "$temp_dir/docker" <<'STUB'
#!/usr/bin/env bash
sleep 10
STUB
chmod +x "$temp_dir/docker"
status=0
output="$(PATH="$temp_dir:$PATH" bash "$root/scripts/wait-for-stack.sh" --timeout 1 2>&1)" || status=$?
if [[ "$status" != 1 || "$output" != *"timed out after 1 seconds"* ]]; then
    printf 'Timeout check failed: status=%s %s\n' "$status" "$output" >&2
    exit 1
fi
printf 'Readiness timeout test passed.\n'
