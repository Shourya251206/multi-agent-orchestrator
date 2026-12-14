# Gate 5 audit (same-AI self-review — NOT an external review)

No independent external review has happened yet.
Each item lists what was checked, the result, and the evidence.

| Concern | Finding | Evidence / action |
|---|---|---|
| Reaper vs completion race | Both are single Lua scripts; predicates are exact complements (`commit iff now < lease_until`, `reap iff lease_until ≤ now`) | `test_lease_boundary_is_strict`, docs/queue.md |
| Stale commit before reaper runs | Rejected by the lease check inside `complete` | `test_expired_lease_rejected_even_before_reaper_runs`, Gate 3 case 8b |
| Script errors causing partial writes | All validation precedes the first write in every script; remaining risk: foreign key of wrong type (WRONGTYPE) mid-write — assumed impossible under our namespace, documented | docs/queue.md |
| Retry off-by-one | `max_attempts` counts the initial attempt; exactly 3 claims then failure | `test_retry_schedule_exact_then_terminal`, Gate 3 case 12 |
| Unbounded RPC/SDK retries | None found: a2a-sdk has no retry code, httpx `retries=0`, MCP calls bounded by `read_timeout_seconds`; worker hard deadline | docs/protocol.md. Caveat: the MCP client inside an agent is bounded by its own timeout, not by the worker deadline |
| Response lost after commit | Replay returns `already_completed` | Gate 3 case 7 (simulated) |
| Coordinator crash after commit | Restart scan registers successor once | Gate 2 restart test, Gate 3 case 6 |
| Duplicate successor | Deterministic ids + create-if-absent; audit counts `registered` events | all e2e audits |
| Model/agent output trusted | **Hardened:** verifier `accepted` must equal the conjunction of its checks (min 1 check); planner/coder task_id+params and verifier rubric_id must match the submitted task | `test_verdict_accepted_flag_must_match_checks`, `test_worker_rejects_output_for_a_different_task` |
| Hidden fixture labels | Trusted rubric params live only in the MCP server's fixture load; `scripted_flawed_revisions` is a visible scripted-backend knob in the task input, documented as such (it drives the deliberate flaw, it is not a scoring label) | fixtures/, backends/scripted.py |
| Retrying permanent errors | Permanent codes go straight to `failed` on attempt 1 | Gate 2/3 tests, Gate 4 p01/p02 |
| SDK exceptions escaping | **Bug #3 found and fixed**; worker loop safety net added | docs/bugs.md |
| Misleading claims | README checked: no exactly-once, no power-loss durability, no LLM-quality, no historical-metric claims; Gate 4 gap explained as largely by construction | README.md, results/gate4/SUMMARY.md |
| Verification script honesty | **Bug #5 found by the clean-checkout run** (stale Docker image masked a failed build) and fixed | docs/bugs.md |

Unresolved / accepted limitations:
* `reconcile_all` scans every run id each pass (O(runs)); fine for a prototype, not for large histories.
* The event stream is never trimmed (needed for audit); unbounded growth in long-lived deployments.
* No heartbeat: slow-but-healthy calls cannot exceed the RPC deadline (by design, see docs/queue.md).
* No auth/TLS between services; trust is network placement only.
* The agent-side MCP call is not cancelled when the worker gives up; remote work can outlive its attempt.
