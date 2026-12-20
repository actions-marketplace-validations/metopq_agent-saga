import unittest
from agent_saga.core import (
    FencingTokenError,
    IdempotencyConflictError,
    SagaEngine,
    SagaState,
    SagaStep,
    StepKind,
    StepState,
    audit_saga_trace,
    canonical_idempotency_key,
    compute_rollback_order,
    to_sarif,
)
from agent_saga.mcp_server import handle_request


class TestAgentSaga(unittest.TestCase):
    def test_diamond_dag_rollback_order(self):
        eng = SagaEngine("dag-1")
        eng.register_step(SagaStep("A", "create_order", {"id": 1}, compensator="delete_order"))
        eng.register_step(SagaStep("B", "reserve_stock", {"id": 1}, depends_on=["A"], compensator="release_stock"))
        eng.register_step(SagaStep("C", "hold_funds", {"id": 1}, depends_on=["A"], compensator="void_hold"))
        for sid in ["A", "B", "C"]:
            eng.execute_step(sid, lambda args, k: {"ok": True})
        order = compute_rollback_order(list(eng.steps.values()))
        self.assertEqual(order[-1], "A")
        self.assertEqual(set(order[:2]), {"B", "C"})
        res = eng.rollback(lambda step: True)
        self.assertEqual(res["state"], SagaState.COMPENSATED.value)
        self.assertTrue(res["audit_chain_valid"])
        eng.close()

    def test_idempotency_replay_and_conflict(self):
        eng = SagaEngine("idem-1")
        eng.register_step(SagaStep("pay", "charge", {"amount": 100}, compensator="refund"))
        calls = []
        r1 = eng.execute_step("pay", lambda a, k: (calls.append(k), {"tx": "t1"})[1])
        # Ephemeral trace_id jitter must replay cached result without re-executing
        r2 = eng.execute_step("pay", lambda a, k: (calls.append(k), {"tx": "t2"})[1], override_args={"amount": 100, "trace_id": "xyz"})
        self.assertEqual(r1, r2)
        self.assertEqual(len(calls), 1)
        # Reusing same explicit key with mutated payload must fail closed
        k1, _ = canonical_idempotency_key("idem-1", "pay", "charge", {"amount": 100})
        with self.assertRaises(IdempotencyConflictError):
            eng.execute_step("pay", lambda a, k: {"tx": "bad"}, explicit_idem_key=k1, override_args={"amount": 1000})
        eng.close()

    def test_timeout_ambiguity_and_fencing_token(self):
        eng = SagaEngine("ambig-1")
        eng.register_step(SagaStep("charge", "charge_card", {"amount": 50}, compensator="refund"))
        res = eng.execute_step("charge", lambda a, k: (_ for _ in ()).throw(TimeoutError("TCP reset")))
        self.assertEqual(res["status"], "AWAITING_RECONCILIATION")
        self.assertEqual(eng.steps["charge"].state, StepState.FAILED_UNKNOWN)
        eng.advance_epoch()
        with self.assertRaises(FencingTokenError):
            eng.execute_step("charge", lambda a, k: {"ok": True}, worker_epoch=1)
        eng.close()

    def test_pivot_blocks_rollback_and_dlq_isolates_branches(self):
        eng = SagaEngine("pivot-1")
        eng.register_step(SagaStep("prep", "stage_db", {}, compensator="unstage_db"))
        eng.register_step(SagaStep("send", "send_wire", {}, kind=StepKind.PIVOT))
        eng.execute_step("prep", lambda a, k: True)
        eng.execute_step("send", lambda a, k: True)
        rb = eng.rollback(lambda s: True)
        self.assertEqual(rb["blocked_by_pivot"], ["send"])
        eng.close()

        eng2 = SagaEngine("dlq-1")
        eng2.register_step(SagaStep("s1", "t1", {}, compensator="c1"))
        eng2.register_step(SagaStep("s2", "t2", {}, compensator="c2"))
        eng2.register_step(SagaStep("s3", "t3", {}, compensator="c3"))
        for sid in ["s1", "s2", "s3"]:
            eng2.execute_step(sid, lambda a, k: True)
        def comp(step):
            if step.step_id == "s2":
                raise RuntimeError("403 Forbidden")
        rb2 = eng2.rollback(comp)
        self.assertEqual(rb2["state"], SagaState.PARTIAL_COMPENSATION.value)
        self.assertEqual(set(rb2["compensated"]), {"s1", "s3"})
        self.assertEqual(len(rb2["dead_letter"]), 1)
        eng2.close()

    def test_audit_sarif_and_mcp(self):
        trace = {"saga_id": "t1", "steps": [{"step_id": "h1", "kind": "COMPENSATABLE", "compensator": None, "state": "FAILED_UNKNOWN"}]}
        rep = audit_saga_trace(trace)
        self.assertFalse(rep["clean"])
        self.assertIn("2.1.0", to_sarif(rep))
        mcp = handle_request({"id": 1, "method": "tools/list"})
        self.assertEqual(len(mcp["result"]["tools"]), 2)


if __name__ == "__main__":
    unittest.main()
