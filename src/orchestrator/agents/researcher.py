"""Researcher A2A service: retrieves fixture evidence through the MCP tool server (Streamable HTTP)."""

from a2a.types import AgentSkill

from orchestrator.agents.common import AgentContext, PermanentAgentError, serve
from orchestrator.models import AgentRequest, PlanOutput
from orchestrator.protocols.mcp_client import MCPToolClient

SKILL = AgentSkill(id="research-fixture-catalog", name="Research fixture catalog",
                   description="Searches the read-only fixture reference catalog over MCP and returns cited findings.",
                   tags=["research", "mcp"], input_modes=["application/json"], output_modes=["application/json"])


async def handle(req: AgentRequest, ctx: AgentContext) -> dict:
    plans = [v for k, v in req.deps.items() if k.endswith(":planner:0")]
    if len(plans) != 1:
        raise PermanentAgentError("researcher requires exactly one committed planner result")
    plan = PlanOutput.model_validate(plans[0])
    async with MCPToolClient(ctx.cfg.mcp_url, timeout_s=ctx.cfg.rpc_timeout_ms / 1000) as mcp:
        hits = await mcp.call("search_reference", {"query": plan.research_query, "limit": 3})
        refs = [await mcp.call("get_reference", {"id": rid}) for rid in hits["ids"][:3]]
        trace = mcp.trace
    if not refs:
        raise PermanentAgentError("no references found for query")
    return {"query": plan.research_query, "references": refs, "mcp_calls": trace, "backend": "deterministic-tools"}


def main() -> None:
    serve("researcher", "Researcher role service (mao reconstruction)", SKILL, handle)


if __name__ == "__main__":
    main()
