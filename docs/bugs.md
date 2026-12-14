# Bugs actually found during this reconstruction (with regression evidence)

| # | Gate | Symptom | Cause | Fix | Regression test |
|---|---|---|---|---|---|
| 1 | 0 | First protocol smoke failed: `InvalidAgentResponseError: Agent should enqueue Task before TaskStatusUpdateEvent event` | a2a-sdk 1.x requires the executor to enqueue a `Task` before status updates; `TaskUpdater.submit()` alone is not enough | enqueue `new_task(...)` first in `RoleExecutor.execute` | every A2A call in `scripts/smoke_gate0.py` and e2e tests |
| 2 | 1 | `register(spec, max_attempts=0)` created a job instead of being rejected | wrapper used `max_attempts or cfg.max_attempts`, so 0 fell back to the default and never reached the Lua validation | explicit `is None` check | `tests/integration/test_queue.py::test_register_rejects_invalid_args_before_writing` |
