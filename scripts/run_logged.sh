#!/usr/bin/env bash
# Usage: scripts/run_logged.sh <results-subdir> <name> -- <command...>
# Captures combined output, UTC start/end and the exit code as evidence.
set -uo pipefail
dir="results/$1"; name="$2"; shift 3
mkdir -p "$dir"
log="$dir/$name.log"
{ echo "# cmd: $*"; echo "# start_utc: $(date -u +%FT%TZ)"; echo "# git_sha: $(git rev-parse --short HEAD 2>/dev/null || echo none)"; } > "$log"
"$@" >> "$log" 2>&1
rc=$?
{ echo "# end_utc: $(date -u +%FT%TZ)"; echo "# exit_code: $rc"; } >> "$log"
echo "$name exit=$rc ($log)"
exit $rc
