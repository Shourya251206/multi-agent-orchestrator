"""Verifier A2A service: checks a candidate against a trusted rubric through MCP check_artifact.

A rubric rejection is a VALID result (accepted=false), not an error.
"""

from a2a.types import AgentSkill

from orchestrator.agents.common import AgentContext, PermanentAgentError, serve
from orchestrator.models import AgentRequest, CandidateOutput, PlanOutput
from orchestrator.protocols.mcp_client import MCPToolClient

SKILL = AgentSkill(id="verify-candidate", name="Verify candidate against rubric",
                   description="Runs deterministic rubric checks over MCP; returns accepted true/false with checks.",
                   tags=["verification", "mcp"], input_modes=["application/json"], output_modes=["application/json"])


async def handle(req: AgentRequest, ctx: AgentContext) -> dict:
    plans = [v for k, v in req.deps.items() if k.endswith(":planner:0")]
    cands = [v for k, v in req.deps.items() if k.endswith(f":coder:{req.revision}")]
    if len(plans) != 1 or len(cands) != 1:
        raise PermanentAgentError("verifier requires the plan and the candidate of the same revision")
    plan = PlanOutput.model_validate(plans[0])
    cand = CandidateOutput.model_validate(cands[0])
    async with MCPToolClient(ctx.cfg.mcp_url, timeout_s=ctx.cfg.rpc_timeout_ms / 1000) as mcp:
        verdict = await mcp.call("check_artifact", {"artifact": cand.model_dump(), "rubric_id": plan.rubric_id})
        trace = mcp.trace
    return {"accepted": bool(verdict["accepted"]), "rubric_id": verdict["rubric_id"], "revision": req.revision,
            "checks": verdict["checks"], "mcp_calls": trace, "backend": "deterministic-rubric"}


def main() -> None:
    serve("verifier", "Verifier role service (mao reconstruction)", SKILL, handle)


if __name__ == "__main__":
    main()
