"""Coder A2A service: produces a typed candidate artifact (a delay table), never executable code."""

from a2a.types import AgentSkill

from orchestrator.agents.common import AgentContext, PermanentAgentError, serve
from orchestrator.models import AgentRequest, FindingsOutput, PlanOutput, VerdictOutput

SKILL = AgentSkill(id="produce-candidate-table", name="Produce candidate delay table",
                   description="Builds a bounded JSON candidate artifact from the committed plan and findings.",
                   tags=["coding"], input_modes=["application/json"], output_modes=["application/json"])


async def handle(req: AgentRequest, ctx: AgentContext) -> dict:
    plan = [v for k, v in req.deps.items() if k.endswith(":planner:0")]
    found = [v for k, v in req.deps.items() if k.endswith(":researcher:0")]
    verdicts = [v for k, v in req.deps.items() if ":verifier:" in k]
    if len(plan) != 1 or len(found) != 1 or len(verdicts) > 1:
        raise PermanentAgentError("coder requires plan + findings (+ at most one prior verdict)")
    if (req.revision > 0) != bool(verdicts):
        raise PermanentAgentError("revision > 0 requires exactly the previous verdict")
    p = PlanOutput.model_validate(plan[0]).model_dump()
    f = FindingsOutput.model_validate(found[0]).model_dump()
    v = VerdictOutput.model_validate(verdicts[0]).model_dump() if verdicts else None
    return await ctx.backend.code(req.task, p, f, req.revision, v)


def main() -> None:
    serve("coder", "Coder role service (mao reconstruction)", SKILL, handle)


if __name__ == "__main__":
    main()
