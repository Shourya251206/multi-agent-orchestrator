"""Gate 1 negative control: deliberately weaken the queue (test-only mutations) and require the
real-Redis tests to FAIL; then require the restored implementation to PASS.

Mutations:
  token_check     - strip the current-token guard from complete.lua / retry_or_fail.lua
  lease_check     - strip the strict lease-deadline guard from complete.lua
  nonatomic_claim - replace the Lua claim with a racy check-then-set over separate round trips
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "gate1"
T = "tests/integration/test_queue.py"
CASES = {
    "token_check": [f"{T}::test_stale_token_rejected_after_reap_and_new_attempt", f"{T}::test_stale_token_cannot_retry_or_fail"],
    "lease_check": [f"{T}::test_expired_lease_rejected_even_before_reaper_runs", f"{T}::test_lease_boundary_is_strict"],
    "nonatomic_claim": [f"{T}::test_concurrent_claim_single_job_one_winner", f"{T}::test_two_os_processes_race_every_job_claimed_once"],
}


def run(tests: list[str], mutation: str | None) -> dict:
    env = dict(os.environ)
    env.pop("MAO_TEST_MUTATION", None)
    if mutation:
        env["MAO_TEST_MUTATION"] = mutation
    p = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *tests],
                       cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
    tail = p.stdout.strip().splitlines()[-1] if p.stdout.strip() else p.stderr[-300:]
    return {"mutation": mutation, "tests": tests, "exit_code": p.returncode, "summary": tail}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    rows = []
    ok = True
    for m, tests in CASES.items():
        mutated = run(tests, m)
        restored = run(tests, None)
        killed = mutated["exit_code"] != 0
        passes = restored["exit_code"] == 0
        ok &= killed and passes
        rows.append({"mutation": m, "mutant_killed": killed, "restored_passes": passes,
                     "mutated_run": mutated, "restored_run": restored})
        print(f"{m}: mutant {'KILLED' if killed else 'SURVIVED'} ({mutated['summary']}); restored {'PASS' if passes else 'FAIL'} ({restored['summary']})")
    (OUT / "mutation_check.json").write_text(json.dumps({"utc": datetime.now(UTC).isoformat(), "ok": ok, "rows": rows}, indent=1))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
