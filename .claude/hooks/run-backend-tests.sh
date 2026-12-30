#!/usr/bin/env bash
# Stop hook: run the backend test suite when Claude finishes a turn.
# On failure, exit 2 so Claude sees the output and keeps working to fix it.

input=$(cat)

# Avoid an endless loop: if Claude is already continuing because of this hook, let it stop.
if printf '%s' "$input" | grep -q '"stop_hook_active"[[:space:]]*:[[:space:]]*true'; then
  exit 0
fi

cd "${CLAUDE_PROJECT_DIR:-.}/backend" || exit 0

out=$(uv run --extra dev pytest -q 2>&1)
status=$?

# 0 = all passed, 5 = no tests collected
if [ "$status" -eq 0 ] || [ "$status" -eq 5 ]; then
  exit 0
fi

{
  echo "Backend tests failed (uv run --extra dev pytest -q in backend/, exit $status). Fix them before finishing:"
  printf '%s\n' "$out" | tail -n 40
} >&2
exit 2
