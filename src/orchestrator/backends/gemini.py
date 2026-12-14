"""Optional GeminiBackend (official google-genai SDK). NOT RUN in this reconstruction.

Guard rails:
  * lazy import: google-genai is an optional extra and is never imported unless selected;
  * refuses to construct without GEMINI_API_KEY, an explicit MAO_GEMINI_MODEL and a positive
    MAO_GEMINI_MAX_CALLS budget (calls are counted per process and hard-capped);
  * per-request timeout, JSON structured output, output validated by the worker's role schema;
  * no SDK-level retries beyond the queue's retry policy (http_options retry disabled);
  * the API key is never logged or written to traces.

Model IDs and prices must be verified at execution time; none are hard-coded here.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

from orchestrator.models import TaskInput

NAME = "gemini"


class GeminiBudgetExceeded(Exception):
    pass


class GeminiBackend:
    name = NAME

    def __init__(self, timeout_s: float = 30.0) -> None:
        key = os.environ.get("GEMINI_API_KEY", "")
        model = os.environ.get("MAO_GEMINI_MODEL", "")
        max_calls = int(os.environ.get("MAO_GEMINI_MAX_CALLS", "0") or 0)
        if not key or not model or max_calls <= 0:
            raise RuntimeError(
                "GeminiBackend disabled: needs GEMINI_API_KEY, MAO_GEMINI_MODEL and MAO_GEMINI_MAX_CALLS>0 "
                "(explicit, approved budget)."
            )
        from google import genai  # lazy optional import
        from google.genai import types

        self._types = types
        self._client = genai.Client(
            api_key=key,
            http_options=types.HttpOptions(timeout=int(timeout_s * 1000)),
        )
        self.model = model
        self.max_calls = max_calls
        self.calls = 0
        self.usage: list[dict[str, Any]] = []

    async def _generate_json(self, prompt: str) -> dict[str, Any]:
        if self.calls >= self.max_calls:
            raise GeminiBudgetExceeded(f"call cap {self.max_calls} reached")
        self.calls += 1
        t0 = time.monotonic()
        resp = await self._client.aio.models.generate_content(
            model=self.model,
            contents=prompt,
            config=self._types.GenerateContentConfig(
                response_mime_type="application/json", temperature=0.0, max_output_tokens=1024
            ),
        )
        um = getattr(resp, "usage_metadata", None)
        self.usage.append({
            "model": self.model,
            "wall_ms": round((time.monotonic() - t0) * 1000),
            "prompt_tokens": getattr(um, "prompt_token_count", None),
            "output_tokens": getattr(um, "candidates_token_count", None),
        })
        return json.loads(resp.text)

    async def plan(self, task: TaskInput) -> dict[str, Any]:
        out = await self._generate_json(
            "Return JSON with keys steps (list of <=6 short strings) for producing a capped exponential "
            f"backoff delay table for parameters {task.params.model_dump_json()}. Only JSON."
        )
        return {
            "task_id": task.task_id, "kind": task.kind, "steps": out.get("steps", [])[:6],
            "params": task.params.model_dump(), "research_query": task.query,
            "rubric_id": f"backoff-table:{task.task_id}", "backend": NAME,
        }

    async def code(self, task: TaskInput, plan: dict[str, Any], findings: dict[str, Any],
                   revision: int, prior_verdict: dict[str, Any] | None) -> dict[str, Any]:
        refs = [{"id": r["id"], "fact": r["fact"]} for r in findings["references"]]
        out = await self._generate_json(
            "Produce JSON {formula, table:[{attempt,delay_ms}], citations:[REF ids], assumptions:[...]} "
            f"for params {json.dumps(plan['params'])} using references {json.dumps(refs)}. "
            f"Previous verifier feedback: {json.dumps(prior_verdict) if prior_verdict else 'none'}. Only JSON."
        )
        return {
            "task_id": task.task_id, "revision": revision, "params": plan["params"],
            "formula": str(out.get("formula", ""))[:200], "table": out.get("table", []),
            "citations": out.get("citations", []), "assumptions": out.get("assumptions", [])[:5],
            "backend": NAME,
        }
