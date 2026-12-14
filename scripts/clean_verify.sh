#!/usr/bin/env bash
# Clean-checkout verification: fresh clone from the git bundle, brand-new venv from uv.lock (--frozen),
# all committed results deleted first so nothing is reused.
# Usage: scripts/clean_verify.sh [source-repo] [dest-dir]   (needs uv, redis-server, docker; uses ports 6390, 8101-8110)
set -uo pipefail
SRC="${1:-$(git -C "$(dirname "$0")/.." rev-parse --show-toplevel)}"
DST="${2:-$(mktemp -d)/mao-clean}"
rm -rf "$DST"
git clone -q "$SRC" "$DST" && cd "$DST"
echo "clone_sha=$(git rev-parse HEAD)"
rm -rf results && mkdir results
export UV_PROJECT_ENVIRONMENT="$DST/.venv"
uv sync --frozen -q 2>&1 | grep -v UV_NATIVE
echo "venv_python=$(.venv/bin/python --version)"
.venv/bin/python -c "import importlib.metadata as m;print({p:m.version(p) for p in ['a2a-sdk','mcp','redis','pydantic','httpx','fastapi','uvicorn','pytest']})"
rc=0
scripts/run_logged.sh clean 01_pytest_full -- .venv/bin/python -m pytest tests -v -p no:cacheprovider -rA --junitxml=results/clean/junit.xml || rc=1
scripts/run_logged.sh clean 02_smoke_gate0 -- .venv/bin/python scripts/smoke_gate0.py || rc=1
scripts/run_logged.sh clean 03_mutation_check -- .venv/bin/python scripts/mutation_check.py || rc=1
scripts/run_logged.sh clean 04_compose_e2e -- scripts/compose_e2e.sh clean || rc=1
echo "overall_rc=$rc"
exit $rc
