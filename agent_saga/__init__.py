"""agent-saga: Zero-dependency transactional rollback and idempotency engine for AI agents."""
from agent_saga.core import (
    IdempotencyConflictError,
    FencingTokenError,
    SagaState,
    StepKind,
    StepState,
    SagaStep,
    SagaEngine,
    canonical_idempotency_key,
    compute_rollback_order,
    audit_saga_trace,
    to_markdown,
    to_sarif,
)

__version__ = "1.0.0"
__all__ = [
    "IdempotencyConflictError",
    "FencingTokenError",
    "SagaState",
    "StepKind",
    "StepState",
    "SagaStep",
    "SagaEngine",
    "canonical_idempotency_key",
    "compute_rollback_order",
    "audit_saga_trace",
    "to_markdown",
    "to_sarif",
]
