"""Read-only MCP fixture tool server (official MCP Python SDK, Streamable HTTP transport).

Tools:
  search_reference(query, limit)      -> ranked reference ids from the fixture catalog
  get_reference(id)                   -> one reference record
  check_artifact(artifact, rubric_id) -> deterministic schema/rubric checks (no code execution)

All content is fixture-only; no tool touches the network, the filesystem beyond the fixture
files loaded at startup, or Redis. ToolAnnotations(readOnlyHint=True) is a hint, not a sandbox.
"""

from __future__ import annotations

import argparse
import json
import re
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from orchestrator.config import REPO_ROOT, load_config
from orchestrator.models import CandidateOutput

FIXTURES = REPO_ROOT / "fixtures"
_REF_ID = re.compile(r"^REF-[0-9]{3}$")
_RUBRIC = re.compile(r"^backoff-table:([a-z0-9\-]{1,40})$")
MAX_QUERY = 200
MAX_LIMIT = 5
MAX_ARTIFACT_BYTES = 16384


def _load_catalog() -> dict[str, dict[str, Any]]:
    data = json.loads((FIXTURES / "catalog.json").read_text())
    return {r["id"]: r for r in data["references"]}


def _load_trusted_params() -> dict[str, dict[str, int]]:
    """Trusted expected parameters per task id (dev + held-out). Never sent to agents as labels."""
    out: dict[str, dict[str, int]] = {}
    for split in ("dev", "eval"):
        for t in json.loads((FIXTURES / split / "tasks.json").read_text())["tasks"]:
            out[t["task_id"]] = t["params"]
    return out


CATALOG = _load_catalog()
TRUSTED = _load_trusted_params()
RO = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)

mcp = MCPServer(name="mao-fixture-tools", version="0.1.0", instructions="Read-only fixture tools.")


@mcp.tool(annotations=RO)
def search_reference(query: str, limit: int = 3) -> dict[str, Any]:
    """Search the fixture reference catalog by keyword overlap. Returns at most 5 ids."""
    if not isinstance(query, str) or not query.strip() or len(query) > MAX_QUERY:
        raise ToolError(f"query must be 1..{MAX_QUERY} chars")
    if not isinstance(limit, int) or not 1 <= limit <= MAX_LIMIT:
        raise ToolError(f"limit must be 1..{MAX_LIMIT}")
    words = {w for w in re.findall(r"[a-z0-9\-]+", query.lower())}
    scored = []
    for rid, ref in CATALOG.items():
        hay = set(ref["tags"]) | set(re.findall(r"[a-z0-9\-]+", ref["title"].lower()))
        score = len(words & hay)
        if score:
            scored.append((-score, rid))
    scored.sort()
    return {"query": query, "ids": [rid for _, rid in scored[:limit]], "catalog_size": len(CATALOG)}


@mcp.tool(annotations=RO)
def get_reference(id: str) -> dict[str, Any]:  # noqa: A002 - tool parameter name is part of the contract
    """Fetch one reference by id (REF-NNN)."""
    if not isinstance(id, str) or not _REF_ID.match(id):
        raise ToolError("id must match REF-NNN")
    ref = CATALOG.get(id)
    if ref is None:
        raise ToolError(f"unknown reference {id}")
    return {"id": ref["id"], "title": ref["title"], "fact": ref["fact"]}


def expected_table(base_ms: int, cap_ms: int, attempts: int) -> list[dict[str, int]]:
    return [{"attempt": k, "delay_ms": min(cap_ms, base_ms * 2 ** (k - 1))} for k in range(1, attempts + 1)]


@mcp.tool(annotations=RO)
def check_artifact(artifact: dict[str, Any], rubric_id: str) -> dict[str, Any]:
    """Deterministic rubric check of a candidate backoff table. Does not execute anything."""
    if len(json.dumps(artifact)) > MAX_ARTIFACT_BYTES:
        raise ToolError("artifact too large")
    m = _RUBRIC.match(rubric_id or "")
    if not m:
        raise ToolError("unknown rubric id format")
    task_id = m.group(1)
    trusted = TRUSTED.get(task_id)
    if trusted is None:
        raise ToolError(f"no rubric for task {task_id}")
    checks: list[dict[str, Any]] = []
    try:
        cand = CandidateOutput.model_validate(artifact)
    except Exception as exc:  # schema failure is a rubric failure, not a tool crash
        checks.append({"name": "schema", "passed": False, "detail": str(exc)[:300]})
        return {"rubric_id": rubric_id, "accepted": False, "checks": checks}
    checks.append({"name": "schema", "passed": True, "detail": "CandidateOutput valid"})
    p = cand.params.model_dump()
    checks.append({"name": "params_match_trusted", "passed": p == trusted,
                   "detail": f"artifact={p} trusted={trusted}"[:300]})
    exp = expected_table(**trusted)
    got = [r.model_dump() for r in cand.table]
    first_bad = next((i for i, (a, b) in enumerate(zip(got, exp)) if a != b), None)
    ok_table = got == exp
    checks.append({"name": "table_matches_formula", "passed": ok_table,
                   "detail": "ok" if ok_table else f"len got={len(got)} exp={len(exp)} first_mismatch_index={first_bad}"})
    cap_ok = all(r["delay_ms"] <= trusted["cap_ms"] for r in got)
    checks.append({"name": "cap_respected", "passed": cap_ok, "detail": f"cap={trusted['cap_ms']}"})
    unknown = [c for c in cand.citations if c not in CATALOG]
    checks.append({"name": "citations_exist", "passed": not unknown, "detail": f"unknown={unknown}"})
    cites_formula = "REF-001" in cand.citations
    checks.append({"name": "cites_formula_reference", "passed": cites_formula, "detail": "requires REF-001"})
    return {"rubric_id": rubric_id, "accepted": all(c["passed"] for c in checks), "checks": checks}


def build_app(host: str = "127.0.0.1"):
    # For loopback binds the SDK enables DNS-rebinding protection (Host must be 127.0.0.1/localhost).
    # Compose binds 0.0.0.0 on a private bridge network with no published port.
    return mcp.streamable_http_app(streamable_http_path="/mcp", json_response=True, host=host)


def main() -> None:
    cfg = load_config()
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=cfg.host)
    ap.add_argument("--port", type=int, default=cfg.ports.mcp)
    args = ap.parse_args()
    import uvicorn

    from orchestrator.wire import WireCapture

    uvicorn.run(WireCapture(build_app(args.host), "mcp"), host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
