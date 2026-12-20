"""Core Saga WAL engine, RFC idempotency keys, DAG rollback, and hash-chained audit log."""
from __future__ import annotations

import dataclasses
import enum
import hashlib
import json
import sqlite3
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping, Sequence


EPHEMERAL_ARG_KEYS = frozenset({"trace_id", "request_id", "timestamp", "retry_count", "attempt"})


class IdempotencyConflictError(Exception):
    """Raised when an idempotency key is reused with a mutated payload fingerprint."""


class FencingTokenError(Exception):
    """Raised when a stale worker attempts to commit with an outdated fencing epoch."""


class SagaState(str, enum.Enum):
    CREATED = "CREATED"
    RUNNING = "RUNNING"
    COMMITTING = "COMMITTING"
    COMMITTED = "COMMITTED"
    COMPENSATING = "COMPENSATING"
    COMPENSATED = "COMPENSATED"
    PARTIAL_COMPENSATION = "PARTIAL_COMPENSATION"
    AWAITING_RECONCILIATION = "AWAITING_RECONCILIATION"


class StepKind(str, enum.Enum):
    COMPENSATABLE = "COMPENSATABLE"
    PIVOT = "PIVOT"
    RETRYABLE = "RETRYABLE"
    READ_ONLY = "READ_ONLY"


class StepState(str, enum.Enum):
    PENDING = "PENDING"
    IN_FLIGHT = "IN_FLIGHT"
    SUCCEEDED = "SUCCEEDED"
    FAILED_DEFINITE = "FAILED_DEFINITE"
    FAILED_UNKNOWN = "FAILED_UNKNOWN"
    COMPENSATE_PENDING = "COMPENSATE_PENDING"
    COMPENSATE_IN_FLIGHT = "COMPENSATE_IN_FLIGHT"
    COMPENSATED = "COMPENSATED"
    COMPENSATE_DEAD_LETTER = "COMPENSATE_DEAD_LETTER"
    IRREVERSIBLE_SKIPPED = "IRREVERSIBLE_SKIPPED"


@dataclasses.dataclass
class SagaStep:
    step_id: str
    tool: str
    args: dict[str, Any]
    kind: StepKind = StepKind.COMPENSATABLE
    depends_on: list[str] = dataclasses.field(default_factory=list)
    compensator: str | None = None
    idempotent_key_valid: bool = True
    state: StepState = StepState.PENDING
    result: Any = None
    error: str | None = None
    seq_no: int = 0


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def strip_ephemeral_args(args: Mapping[str, Any], extra_ignore: Iterable[str] = ()) -> dict[str, Any]:
    ignore = EPHEMERAL_ARG_KEYS | set(extra_ignore)
    return {k: v for k, v in args.items() if k not in ignore}


def canonical_idempotency_key(
    saga_id: str,
    step_id: str,
    tool: str,
    args: Mapping[str, Any],
    extra_ignore: Iterable[str] = (),
) -> tuple[str, str]:
    """Return (rfc_idempotency_key, payload_sha256) with ephemeral keys stripped."""
    clean_args = strip_ephemeral_args(args, extra_ignore=extra_ignore)
    payload = _canonical_json({"saga_id": saga_id, "step_id": step_id, "tool": tool, "args": clean_args})
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return f"saga_{saga_id}_{step_id}_{digest[:32]}", digest


def compute_rollback_order(steps: Sequence[SagaStep]) -> list[str]:
    """Compute reverse-topological (dependents before parents) rollback order with LIFO tie-breaking."""
    succeeded = {s.step_id: s for s in steps if s.state == StepState.SUCCEEDED and s.kind == StepKind.COMPENSATABLE}
    if not succeeded:
        return []
    # Reverse edges: if v depends_on u, then v must compensate BEFORE u (edge v -> u)
    adj: dict[str, list[str]] = {sid: [] for sid in succeeded}
    indeg: dict[str, int] = {sid: 0 for sid in succeeded}
    for sid, step in succeeded.items():
        for dep in step.depends_on:
            if dep in succeeded:
                adj[sid].append(dep)
                indeg[dep] += 1

    ready = sorted(
        [sid for sid, d in indeg.items() if d == 0],
        key=lambda x: succeeded[x].seq_no,
        reverse=True,
    )
    order: list[str] = []
    q = deque(ready)
    while q:
        cur = q.popleft()
        order.append(cur)
        newly_ready: list[str] = []
        for nxt in adj[cur]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                newly_ready.append(nxt)
        if newly_ready:
            merged = list(q) + newly_ready
            merged.sort(key=lambda x: succeeded[x].seq_no, reverse=True)
            q = deque(merged)
    if len(order) != len(succeeded):
        raise ValueError("Cyclic dependency detected in Saga step graph.")
    return order


class SagaEngine:
    """SQLite WAL-backed Saga orchestrator with idempotency, fencing epochs, and hash-chained audit."""

    def __init__(self, saga_id: str, db_path: str = ":memory:") -> None:
        self.saga_id = saga_id
        self.state = SagaState.CREATED
        self.epoch = 1
        self.steps: dict[str, SagaStep] = {}
        self.dead_letter_queue: list[dict[str, Any]] = []
        self._seq = 0
        self._prev_hash = hashlib.sha256(b"GENESIS").hexdigest()
        self._conn = sqlite3.connect(db_path)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=FULL;")
        self._init_schema()
        self._append_event("SAGA_CREATED", None, {"saga_id": saga_id, "epoch": self.epoch})

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS idempotency_store (
                idem_key TEXT PRIMARY KEY,
                payload_hash TEXT NOT NULL,
                state TEXT NOT NULL,
                response_json TEXT
            );
            CREATE TABLE IF NOT EXISTS audit_wal (
                seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
                utc_iso TEXT NOT NULL,
                saga_id TEXT NOT NULL,
                step_id TEXT,
                event_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                prev_hash TEXT NOT NULL,
                event_hash TEXT NOT NULL
            );
            """
        )
        self._conn.commit()

    def _append_event(self, event_type: str, step_id: str | None, payload: Mapping[str, Any]) -> str:
        self._seq += 1
        utc = _utc_now()
        pjson = _canonical_json(payload)
        raw = f"{self._prev_hash}|{self._seq}|{utc}|{self.saga_id}|{step_id or ''}|{event_type}|{pjson}"
        ehash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        self._conn.execute(
            "INSERT INTO audit_wal (utc_iso, saga_id, step_id, event_type, payload_json, prev_hash, event_hash) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (utc, self.saga_id, step_id, event_type, pjson, self._prev_hash, ehash),
        )
        self._conn.commit()
        self._prev_hash = ehash
        return ehash

    def verify_audit_chain(self) -> bool:
        rows = self._conn.execute(
            "SELECT seq_no, utc_iso, saga_id, step_id, event_type, payload_json, prev_hash, event_hash FROM audit_wal ORDER BY seq_no ASC"
        ).fetchall()
        expected_prev = hashlib.sha256(b"GENESIS").hexdigest()
        for seq_no, utc, saga_id, step_id, ev_type, pjson, prev_h, ev_h in rows:
            if prev_h != expected_prev:
                return False
            raw = f"{prev_h}|{seq_no}|{utc}|{saga_id}|{step_id or ''}|{ev_type}|{pjson}"
            if hashlib.sha256(raw.encode("utf-8")).hexdigest() != ev_h:
                return False
            expected_prev = ev_h
        return True

    def advance_epoch(self) -> int:
        """Advance fencing token when a new worker reclaims an orphaned lease."""
        self.epoch += 1
        self._append_event("EPOCH_ADVANCED", None, {"epoch": self.epoch})
        return self.epoch

    def register_step(self, step: SagaStep) -> None:
        if step.kind == StepKind.COMPENSATABLE and not step.compensator:
            raise ValueError(f"Compensatable step '{step.step_id}' must declare a compensator (fail-closed).")
        self.steps[step.step_id] = step

    def execute_step(
        self,
        step_id: str,
        executor: Callable[[dict[str, Any], str], Any],
        *,
        worker_epoch: int | None = None,
        explicit_idem_key: str | None = None,
        override_args: Mapping[str, Any] | None = None,
    ) -> Any:
        if worker_epoch is not None and worker_epoch != self.epoch:
            self._append_event("FENCING_REJECTED", step_id, {"worker_epoch": worker_epoch, "active_epoch": self.epoch})
            raise FencingTokenError(f"Stale worker epoch {worker_epoch} != active epoch {self.epoch}")

        step = self.steps[step_id]
        args = dict(override_args) if override_args is not None else dict(step.args)
        gen_key, payload_hash = canonical_idempotency_key(self.saga_id, step_id, step.tool, args)
        idem_key = explicit_idem_key or gen_key

        row = self._conn.execute(
            "SELECT payload_hash, state, response_json FROM idempotency_store WHERE idem_key = ?",
            (idem_key,),
        ).fetchone()
        if row is not None:
            saved_hash, saved_state, saved_resp = row
            if saved_hash != payload_hash:
                self._append_event("IDEMPOTENCY_CONFLICT", step_id, {"idem_key": idem_key})
                raise IdempotencyConflictError(f"Idempotency key '{idem_key}' reused with different payload.")
            if saved_state == StepState.SUCCEEDED.value:
                self._append_event("IDEMPOTENCY_REPLAY", step_id, {"idem_key": idem_key})
                return json.loads(saved_resp) if saved_resp is not None else None

        self.state = SagaState.RUNNING
        step.state = StepState.IN_FLIGHT
        self._conn.execute(
            "INSERT OR REPLACE INTO idempotency_store (idem_key, payload_hash, state, response_json) VALUES (?, ?, ?, ?)",
            (idem_key, payload_hash, StepState.IN_FLIGHT.value, None),
        )
        self._conn.commit()
        self._append_event("STEP_IN_FLIGHT", step_id, {"tool": step.tool, "idem_key": idem_key})

        try:
            result = executor(args, idem_key)
        except TimeoutError as exc:
            step.state = StepState.FAILED_UNKNOWN
            step.error = str(exc)
            self.state = SagaState.AWAITING_RECONCILIATION
            self._conn.execute(
                "UPDATE idempotency_store SET state = ? WHERE idem_key = ?",
                (StepState.FAILED_UNKNOWN.value, idem_key),
            )
            self._conn.commit()
            self._append_event("STEP_UNKNOWN_IN_FLIGHT", step_id, {"error": str(exc)})
            return {"status": "AWAITING_RECONCILIATION", "step_id": step_id, "error": str(exc)}
        except Exception as exc:
            step.state = StepState.FAILED_DEFINITE
            step.error = str(exc)
            self._conn.execute(
                "UPDATE idempotency_store SET state = ? WHERE idem_key = ?",
                (StepState.FAILED_DEFINITE.value, idem_key),
            )
            self._conn.commit()
            self._append_event("STEP_FAILED_DEFINITE", step_id, {"error": str(exc)})
            raise

        step.state = StepState.SUCCEEDED
        step.result = result
        step.seq_no = self._seq
        self._conn.execute(
            "UPDATE idempotency_store SET state = ?, response_json = ? WHERE idem_key = ?",
            (StepState.SUCCEEDED.value, _canonical_json(result), idem_key),
        )
        self._conn.commit()
        self._append_event("STEP_SUCCEEDED", step_id, {"tool": step.tool})
        return result

    def rollback(
        self,
        compensator_runner: Callable[[SagaStep], Any],
    ) -> dict[str, Any]:
        """Execute reverse-DAG compensation, respecting PIVOT boundaries and isolating DLQ failures."""
        # Check if an irreversible PIVOT step has already succeeded
        pivots_committed = [s.step_id for s in self.steps.values() if s.kind == StepKind.PIVOT and s.state == StepState.SUCCEEDED]
        if pivots_committed:
            self._append_event("ROLLBACK_BLOCKED_BY_PIVOT", None, {"pivots": pivots_committed})
            return {
                "saga_id": self.saga_id,
                "state": self.state.value,
                "blocked_by_pivot": pivots_committed,
                "compensated": [],
                "dead_letter": [],
            }

        self.state = SagaState.COMPENSATING
        order = compute_rollback_order(list(self.steps.values()))
        compensated: list[str] = []
        blocked_parents: set[str] = set()

        for sid in order:
            step = self.steps[sid]
            if sid in blocked_parents:
                step.state = StepState.COMPENSATE_DEAD_LETTER
                self.dead_letter_queue.append({"step_id": sid, "reason": "blocked_by_failed_dependent"})
                continue
            step.state = StepState.COMPENSATE_IN_FLIGHT
            self._append_event("COMPENSATE_IN_FLIGHT", sid, {"compensator": step.compensator})
            try:
                compensator_runner(step)
                step.state = StepState.COMPENSATED
                compensated.append(sid)
                self._append_event("STEP_COMPENSATED", sid, {"compensator": step.compensator})
            except TimeoutError as exc:
                step.state = StepState.FAILED_UNKNOWN
                self.dead_letter_queue.append({"step_id": sid, "reason": f"ambiguous_timeout: {exc}"})
                blocked_parents.update(step.depends_on)
                self._append_event("COMPENSATE_UNKNOWN_TIMEOUT", sid, {"error": str(exc)})
            except Exception as exc:
                step.state = StepState.COMPENSATE_DEAD_LETTER
                self.dead_letter_queue.append({"step_id": sid, "reason": str(exc)})
                blocked_parents.update(step.depends_on)
                self._append_event("COMPENSATE_DEAD_LETTER", sid, {"error": str(exc)})

        if self.dead_letter_queue:
            self.state = SagaState.PARTIAL_COMPENSATION
        else:
            self.state = SagaState.COMPENSATED
        self._append_event("ROLLBACK_FINISHED", None, {"state": self.state.value, "compensated": compensated})
        return {
            "saga_id": self.saga_id,
            "state": self.state.value,
            "compensated": compensated,
            "dead_letter": list(self.dead_letter_queue),
            "audit_chain_valid": self.verify_audit_chain(),
        }

    def close(self) -> None:
        self._conn.close()


def audit_saga_trace(trace: Mapping[str, Any]) -> dict[str, Any]:
    """Audit a serialized Saga execution trace JSON for missing compensators, conflicts, and unrecovered failures."""
    findings: list[dict[str, Any]] = []
    steps = trace.get("steps", [])
    seen_keys: dict[str, str] = {}
    pivot_seen = False

    for st in steps:
        sid = st.get("step_id", "unknown")
        kind = st.get("kind", "COMPENSATABLE")
        state = st.get("state", "PENDING")
        comp = st.get("compensator")
        ikey = st.get("idempotency_key")
        phash = st.get("payload_hash")

        if kind == "COMPENSATABLE" and not comp:
            findings.append({
                "rule_id": "SAGA-001",
                "severity": "HIGH",
                "step_id": sid,
                "controls": ["SOC2-CC8.1", "OWASP-ASI-08"],
                "detail": f"Compensatable step '{sid}' has no declared compensator (fail-closed violation).",
            })
        if ikey and phash:
            if ikey in seen_keys and seen_keys[ikey] != phash:
                findings.append({
                    "rule_id": "SAGA-002",
                    "severity": "CRITICAL",
                    "step_id": sid,
                    "controls": ["SOC2-PI1.2", "OWASP-ASI-02"],
                    "detail": f"Idempotency key '{ikey}' reused with conflicting payload hash.",
                })
            seen_keys[ikey] = phash
        if state == "FAILED_UNKNOWN":
            findings.append({
                "rule_id": "SAGA-003",
                "severity": "HIGH",
                "step_id": sid,
                "controls": ["SOC2-CC7.2", "EU-AI-Act-Art.12"],
                "detail": f"Step '{sid}' ended in FAILED_UNKNOWN (ambiguous in-flight write requires reconciliation).",
            })
        if state == "COMPENSATE_DEAD_LETTER":
            findings.append({
                "rule_id": "SAGA-004",
                "severity": "CRITICAL",
                "step_id": sid,
                "controls": ["SOC2-A1.3", "OWASP-ASI-08"],
                "detail": f"Step '{sid}' compensation failed into Dead-Letter Queue.",
            })
        if kind == "PIVOT" and state == "SUCCEEDED":
            pivot_seen = True
        if pivot_seen and state == "COMPENSATED":
            findings.append({
                "rule_id": "SAGA-005",
                "severity": "CRITICAL",
                "step_id": sid,
                "controls": ["SOC2-CC8.1", "ISO27001-A.8.9"],
                "detail": f"Rollback attempted after committed PIVOT boundary on step '{sid}'.",
            })

    return {
        "saga_id": trace.get("saga_id", "unknown"),
        "step_count": len(steps),
        "clean": len(findings) == 0,
        "finding_count": len(findings),
        "findings": findings,
    }


def to_markdown(report: Mapping[str, Any]) -> str:
    status = "CLEAN" if report["clean"] else "ACTION REQUIRED"
    lines = [
        f"### Agent Saga Audit: {status}",
        f"- **Saga ID:** `{report['saga_id']}` | **Steps:** `{report['step_count']}` | **Findings:** `{report['finding_count']}`",
        "",
    ]
    if report["findings"]:
        lines.append("| Severity | Rule | Step | Controls | Detail |")
        lines.append("| :--- | :--- | :--- | :--- | :--- |")
        for f in report["findings"]:
            ctrls = ", ".join(f["controls"])
            lines.append(f"| {f['severity']} | `{f['rule_id']}` | `{f['step_id']}` | `{ctrls}` | {f['detail']} |")
    return "\n".join(lines)


def to_sarif(report: Mapping[str, Any], artifact_uri: str = "saga_trace.json") -> str:
    results = []
    for f in report["findings"]:
        lvl = "error" if f["severity"] in ("CRITICAL", "HIGH") else "warning"
        results.append({
            "ruleId": f"agent-saga/{f['rule_id']}",
            "level": lvl,
            "message": {"text": f"[{f['step_id']}] {f['detail']} (Controls: {', '.join(f['controls'])})"},
            "locations": [{"physicalLocation": {"artifactLocation": {"uri": artifact_uri}}}],
        })
    sarif = {
        "$schema": "https://json.schemastore.org/sarif-2.1.0.json",
        "version": "2.1.0",
        "runs": [{"tool": {"driver": {"name": "agent-saga", "version": "1.0.0"}}, "results": results}],
    }
    return json.dumps(sarif, indent=2)
