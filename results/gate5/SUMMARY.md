# Gate 5 summary: hardening, clean-checkout verification, docs

Status: **PASS** for everything runnable in this container. Items marked NOT RUN below were out of scope or need a human.

| Check | Result | Evidence |
|---|---|---|
| Audit hardening (verdict consistency, task/params cross-checks) | PASS | commit 82c24e3, tests in `tests/` |
| Full test suite on clean checkout of e728d7d | PASS, 63/63 | `clean_checkout/01_pytest_full.log`, `junit.xml` |
| Gate 0 smoke on clean checkout | PASS | `clean_checkout/02_smoke_gate0.log` |
| Mutation negative controls (3 mutants) | PASS, 3/3 killed | `clean_checkout/03_mutation_check.log` |
| Compose end-to-end on clean checkout | PASS (second attempt) | `clean_checkout/04_compose_e2e.log` |
| Real A2A / MCP wire capture | PASS | `wire/` |
| Docs | Written | `docs/`, `README.md` |

Bug found during this gate (bug 5 in `docs/bugs.md`): the first clean-checkout Compose run
reported PASS on a stale image after `docker build` failed, because `var/wheelhouse` is
git-ignored. The script now rebuilds from scratch and fails on build errors. The misleading
log is kept as `04_compose_e2e.FIRST_ATTEMPT_stale_image.log`.

## NOT RUN
- Live Gemini backend (paid; needs Shourya's approval with a cost estimate).
- Power-loss / host crash durability (only process SIGKILL of Redis was tested).
- External code review by a human.
- A rerun by the candidate themselves.
