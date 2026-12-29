"""relay_miner 专属三组工具导出（全部采用参数类 docstring 单一描述源、原生 RegisteredTool 与 FeedbackOnlyHook）。"""

from .miner_tools import GlobalMinerSessionState, build_global_miner_tools
from .stage2_tools import (
    ClosureVerdict,
    FrozenAvatarPool,
    SealedTextGuard,
    Stage2Submission,
    build_closure_verifier_tools,
    build_guidance_idempotency_key,
    build_stage2_investigator_tools,
    collect_all_string_leaves,
    heartbeat_keepalive,
    validate_stage2_employee_ids,
)
from .tracer_tools import (
    HARD_MAX_TRACE_DEPTH,
    HARD_MAX_TRACE_NODES,
    TraceDecision,
    build_relay_tracer_tools,
)

__all__ = [
    "ClosureVerdict",
    "FrozenAvatarPool",
    "GlobalMinerSessionState",
    "HARD_MAX_TRACE_DEPTH",
    "HARD_MAX_TRACE_NODES",
    "SealedTextGuard",
    "Stage2Submission",
    "TraceDecision",
    "build_closure_verifier_tools",
    "build_global_miner_tools",
    "build_guidance_idempotency_key",
    "build_relay_tracer_tools",
    "build_stage2_investigator_tools",
    "collect_all_string_leaves",
    "heartbeat_keepalive",
    "validate_stage2_employee_ids",
]
