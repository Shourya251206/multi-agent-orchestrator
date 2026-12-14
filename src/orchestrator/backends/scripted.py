"""ScriptedBackend: deterministic role outputs derived only from fixture input.

These outputs are NOT model generated. Anything produced here is labelled backend="scripted".
"""

from __future__ import annotations

from typing import Any

from orchestrator.models import TaskInput

NAME = "scripted"


class ScriptedBackend:
    name = NAME

    async def plan(self, task: TaskInput) -> dict[str, Any]:
        return {
            "task_id": task.task_id,
            "kind": task.kind,
            "steps": [
                "Restate parameters (base_ms, cap_ms, attempts)",
                "Retrieve formula and convention references from the fixture catalog",
                "Produce per-attempt delay table in integer milliseconds",
                "Verify table against trusted rubric",
            ],
            "params": task.params.model_dump(),
            "research_query": task.query,
            "rubric_id": f"backoff-table:{task.task_id}",
            "backend": NAME,
        }

    async def code(self, task: TaskInput, plan: dict[str, Any], findings: dict[str, Any],
                   revision: int, prior_verdict: dict[str, Any] | None) -> dict[str, Any]:
        p = plan["params"]
        flawed = revision < task.scripted_flawed_revisions
        table = []
        for k in range(1, p["attempts"] + 1):
            raw = p["base_ms"] * 2 ** (k - 1)
            table.append({"attempt": k, "delay_ms": raw if flawed else min(p["cap_ms"], raw)})
        ref_ids = [r["id"] for r in findings["references"]]
        citations = ["REF-001"] if "REF-001" in ref_ids else ref_ids[:1]
        citations += [r for r in ref_ids if r not in citations][:1]
        assumptions = ["attempt numbering starts at 1 for the first retry delay", "no jitter in table"]
        if flawed:
            assumptions.append("SCRIPTED FLAW: cap intentionally omitted in this revision")
        return {
            "task_id": task.task_id,
            "revision": revision,
            "params": p,
            "formula": "delay_ms(k) = min(cap_ms, base_ms * 2^(k-1))",
            "table": table,
            "citations": citations,
            "assumptions": assumptions,
            "backend": NAME,
        }
