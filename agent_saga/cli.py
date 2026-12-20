"""CLI for agent-saga."""
from __future__ import annotations
import argparse
import json
import sys
from pathlib import Path
from agent_saga.core import audit_saga_trace, canonical_idempotency_key, to_markdown, to_sarif


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="agent-saga", description="Transactional Saga WAL & rollback auditor for AI agents.")
    sub = p.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("audit", help="Audit a Saga execution trace JSON file.")
    a.add_argument("trace_json")
    a.add_argument("--format", choices=["markdown", "json", "sarif"], default="markdown")

    k = sub.add_parser("idem-key", help="Compute RFC-aligned canonical idempotency key.")
    k.add_argument("--saga-id", required=True)
    k.add_argument("--step-id", required=True)
    k.add_argument("--tool", required=True)
    k.add_argument("--args-json", default="{}")

    args = p.parse_args(argv)
    if args.cmd == "idem-key":
        key, digest = canonical_idempotency_key(args.saga_id, args.step_id, args.tool, json.loads(args.args_json))
        print(json.dumps({"idempotency_key": key, "payload_sha256": digest}, indent=2))
        return 0

    trace = json.loads(Path(args.trace_json).read_text(encoding="utf-8"))
    rep = audit_saga_trace(trace)
    if args.format == "sarif":
        print(to_sarif(rep, artifact_uri=args.trace_json))
    elif args.format == "json":
        print(json.dumps(rep, indent=2))
    else:
        print(to_markdown(rep))
    return 0 if rep["clean"] else 1


if __name__ == "__main__":
    sys.exit(main())
