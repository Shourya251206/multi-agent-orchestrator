"""Planner A2A service: turns a fixture task into a bounded, typed plan."""

from a2a.types import AgentSkill

from orchestrator.agents.common import AgentContext, serve
from orchestrator.models import AgentRequest

SKILL = AgentSkill(id="plan-backoff-table", name="Plan backoff table task",
                   description="Produces a bounded plan (<=6 steps), parameters, research query and rubric id.",
                   tags=["planning"], input_modes=["application/json"], output_modes=["application/json"])


async def handle(req: AgentRequest, ctx: AgentContext) -> dict:
    if req.deps:
        from orchestrator.agents.common import PermanentAgentError
        raise PermanentAgentError("planner takes no dependencies")
    return await ctx.backend.plan(req.task)


def main() -> None:
    serve("planner", "Planner role service (mao reconstruction)", SKILL, handle)


if __name__ == "__main__":
    main()
