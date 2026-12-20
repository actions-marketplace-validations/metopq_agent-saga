"""Zero-dependency stdio MCP server exposing agent-saga tools."""
from __future__ import annotations
import json
import sys
from typing import Any
from agent_saga.core import audit_saga_trace, canonical_idempotency_key


def handle_request(req: dict[str, Any]) -> dict[str, Any]:
    rid = req.get("id")
    method = req.get("method")
    if method == "initialize":
        return {"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": "2024-11-05", "serverInfo": {"name": "agent-saga", "version": "1.0.0"}, "capabilities": {"tools": {}}}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": rid, "result": {"tools": [
            {"name": "canonical_idempotency_key", "description": "Generate deterministic RFC-aligned idempotency key stripping ephemeral args."},
            {"name": "audit_saga_trace", "description": "Audit a multi-step agent Saga trace for missing compensators, conflicts, and DLQ failures."},
        ]}}
    if method == "tools/call":
        params = req.get("params", {})
        name = params.get("name")
        args = params.get("arguments", {})
        if name == "canonical_idempotency_key":
            key, digest = canonical_idempotency_key(args["saga_id"], args["step_id"], args["tool"], args.get("args", {}))
            return {"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": json.dumps({"idempotency_key": key, "payload_sha256": digest})}]}}
        if name == "audit_saga_trace":
            rep = audit_saga_trace(args.get("trace", {}))
            return {"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": json.dumps(rep)}]}}
    return {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": f"Unknown method: {method}"}}


def main() -> int:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        resp = handle_request(json.loads(line))
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
