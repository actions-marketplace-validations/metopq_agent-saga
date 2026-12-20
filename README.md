# agent-saga

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB.svg)](pyproject.toml)
[![Dependencies: Zero](https://img.shields.io/badge/dependencies-0-brightgreen.svg)](#installation)
[![MCP Server](https://img.shields.io/badge/MCP-stdio%20server-purple.svg)](#built-in-mcp-server)
[![SARIF 2.1.0](https://img.shields.io/badge/SARIF-2.1.0-orange.svg)](#github-actions-marketplace)

**Git Revert for Autonomous AI Agents — Zero-Dependency Transactional Rollback, SQLite WAL Saga Engine, RFC Idempotency Keys, and Reverse-DAG Compensation.**

`agent-saga` brings distributed-systems transaction discipline to multi-step AI agent workflows: deterministic idempotency fingerprinting, reverse-topological DAG rollback, `PIVOT` boundary enforcement, `UNKNOWN_IN_FLIGHT` ambiguity containment, dead-letter queue isolation, fencing-token lease protection, and a SHA-256 hash-chained audit WAL—built strictly on the Python 3.10+ standard library.

---

## Executive Thesis & 2025–2026 Research Context

Durable state checkpointing is **not** transactional rollback. Replaying a failed agent step that already charged a payment card or booked a flight creates duplicate charges and corrupted external state:

- **Costly reversals in production:** **82%** of enterprise leaders report AI agents taking consequential actions; **79.4%** required manual reversal, and **93.2%** of those reversals were moderately or very costly ([Kore.ai Agent Productivity Index, Nov 2026](https://www.kore.ai/blog/ai-agent-governance-gap-research)).
- **Deterministic vs. LLM-based compensation:** The **Robust Agent Compensation (RAC)** study (WSO2, ACM CAIS '26, [arXiv:2605.03409v2](https://arxiv.org/html/2605.03409)) proved deterministic log-based compensation achieved **99%–100%** completion on τ²-bench while cutting latency and token burn by **3–20×** compared to LLM-driven replanning (`SagaLLM`, [arXiv:2503.11951](https://arxiv.org/abs/2503.11951)).
- **Ambiguous tool outcomes:** Research on evidence-guided recovery ([arXiv:2610.41453v1, Oct 2026](https://arxiv.org/html/2610.41453v1)) showed that naively retrying timed-out writes causes duplicate side effects; deterministic ambiguity shields lifted safe completions by **+36.2 pp** (`p = 0.0078`).
- **Standardized idempotency:** Aligns directly with the IETF `Idempotency-Key` HTTP Header specification ([draft-ietf-httpapi-idempotency-key-header, Nov 2026](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/)).

---

## Saga Transaction & Recovery Architecture

```mermaid
flowchart LR
    Step["Agent Tool Call\n(step_id, tool, args)"] --> Fence["Fencing Epoch Guard\n(Anti-Zombie Worker)"]
    Fence --> Idem["RFC Idempotency Canonicalizer\n(Strips trace_id / timestamp)"]
    Idem -->|"Conflict"| Reject["IdempotencyConflictError\n(Fail Closed)"]
    Idem -->|"Cached"| Replay["Deterministic Cached Replay"]
    Idem -->|"New"| WAL["SQLite WAL\n(synchronous=FULL + SHA-256 Chain)"]
    WAL --> Exec["Execute Tool"]
    Exec -->|"Timeout / 5xx"| Recon["AWAITING_RECONCILIATION\n(No Unsafe Auto-Retry)"]
    Exec -->|"Failure"| DAG["Reverse-DAG Rollback\n(Kahn Topo Sort + LIFO)"]
    DAG -->|"Compensator Fails"| DLQ["Dead-Letter Queue\n(PARTIAL_COMPENSATION)"]
    DAG -->|"Success"| Comp["COMPENSATED"]
```

---

## Formal Mathematical & State-Machine Specification

### 1. Canonical Idempotency Fingerprinting

Let $a_{\text{clean}} = a \setminus \{\text{trace\_id}, \text{request\_id}, \text{timestamp}, \text{retry\_count}, \text{attempt}\}$. The payload digest and RFC-9651-compatible idempotency key are:

$$h = \text{SHA-256}\big(C(\{\text{saga\_id}, \text{step\_id}, \text{tool}, a_{\text{clean}}\})\big)$$

$$K_{\text{idem}} = \texttt{"saga\_"} \parallel \text{saga\_id} \parallel \texttt{"\_"} \parallel \text{step\_id} \parallel \texttt{"\_"} \parallel h_{0:32}$$

Reusing $K_{\text{idem}}$ with a different digest $h' \neq h$ raises `IdempotencyConflictError` before touching any external API.

### 2. Reverse-DAG Compensation Order

Given dependency edges $(u \to v)$ ("step $v$ consumes output of $u$"), `compute_rollback_order` executes Kahn's topological sort on the **reversed subgraph** of `SUCCEEDED` `COMPENSATABLE` steps, breaking ties by descending WAL `seq_no` (LIFO). Dependents $v$ are guaranteed to compensate strictly before parents $u$.

### 3. Pivot Transaction Boundary & Dead-Letter Isolation

- Steps are classified into `COMPENSATABLE`, `PIVOT` (irreversible point of no return, e.g. `send_wire`), `RETRYABLE`, or `READ_ONLY`. Once a `PIVOT` succeeds, backward rollback is blocked to prevent impossible state divergence.
- If a compensator fails, its step moves to `COMPENSATE_DEAD_LETTER` and blocks only its direct upstream parents; independent branches still roll back cleanly (`PARTIAL_COMPENSATION`).

### 4. Tamper-Evident Audit WAL

$$H_0 = \text{SHA-256}(\text{"GENESIS"}), \qquad H_i = \text{SHA-256}(H_{i-1} \parallel \text{seq}_i \parallel t_i \parallel \text{saga\_id} \parallel \text{step\_id} \parallel \text{event}_i \parallel C(p_i))$$

---

## Installation & Quickstart

```bash
git clone https://github.com/metopq/agent-saga.git
cd agent-saga
pip install -e .
python3 -m unittest discover -s tests -v
```

### Python SDK Example

```python
from agent_saga import SagaEngine, SagaStep

eng = SagaEngine("order-901", db_path="saga.db")
eng.register_step(SagaStep("A", "create_order", {"sku": "PRO"}, compensator="delete_order"))
eng.register_step(SagaStep("B", "reserve_stock", {"sku": "PRO"}, depends_on=["A"], compensator="release_stock"))

eng.execute_step("A", lambda args, key: {"order_id": "ord_1"})
eng.execute_step("B", lambda args, key: {"hold_id": "h_1"})

# Roll back B strictly before A if downstream step C fails
report = eng.rollback(lambda step: print("Compensating", step.step_id, "via", step.compensator))
assert report["audit_chain_valid"]
```

### CLI & Built-In MCP Server

```bash
agent-saga audit examples/saga_trace.json --format markdown
agent-saga audit examples/saga_trace.json --format sarif > saga.sarif
agent-saga idem-key --saga-id s1 --step-id pay --tool charge --args-json '{"amount": 100}'
agent-saga-mcp
```

---

## GitHub Actions Marketplace

```yaml
- uses: metopq/agent-saga@v1.0.0
  with:
    plan: examples/saga_trace.json
    format: sarif
```

---

## Compliance Mapping

| Rule / Mechanism | SOC 2 Type II | ISO/IEC 27001:2022 | NIST AI RMF 1.0 | OWASP ASI 2026 | EU AI Act |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Missing Compensator (`SAGA-001`) | `CC8.1` | `A.8.9` | `MANAGE` | `ASI08` | `Art. 15` |
| Idempotency Conflict (`SAGA-002`) | `PI1.2` | `A.8.15` | `MEASURE` | `ASI02` | — |
| Ambiguous In-Flight (`SAGA-003`) | `CC7.2` | `A.8.17` | `MANAGE` | `ASI08` | `Art. 12` |
| Compensation DLQ (`SAGA-004`) | `A1.3` | `A.8.15` | `MANAGE` | `ASI08` | `Art. 12` |
| Hash-Chained Audit WAL | `CC7.2` | `A.8.15` | `GOVERN` | `ASI08` | `Art. 12`, `Art. 19` |

## License

MIT © 2026 Rashid ([metopq](https://github.com/metopq)).
