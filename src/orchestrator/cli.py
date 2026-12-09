"""Minimal command line entry point for the orchestrator.

The CLI targets the simulator backend so the behaviour is demonstrable
without root or a real btrfs filesystem; a production build would inject a
subprocess-backed :class:`StorageBackend` instead.
"""

from __future__ import annotations

import argparse
import json

from .backend import SimBackend
from .coordinator import Coordinator
from .iobudget import IoBudget, SimLink, SystemClock
from .models import Policy


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="orchestrator",
        description="Coordinate btrfs replace and balance safely",
    )
    parser.add_argument("--state-dir", required=True)
    sub = parser.add_subparsers(dest="command", required=True)

    replace = sub.add_parser("replace", help="register a device replace")
    replace.add_argument("--source", required=True)
    replace.add_argument("--target", required=True)
    replace.add_argument("--deadline", type=float, required=True)

    balance = sub.add_parser("balance", help="register a balance")
    balance.add_argument("--deadline", type=float, required=True)

    run = sub.add_parser("run", help="drain the migration queue")
    run.add_argument("--max-steps", type=int, default=None)
    run.add_argument("--link-bps", type=float, default=1_000_000_000.0)
    run.add_argument("--baseline-bps", type=float, default=200_000_000.0)

    sub.add_parser("status", help="print operations and redundancy")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    backend = SimBackend(args.state_dir)
    with Coordinator(args.state_dir, backend=backend) as coordinator:
        if args.command == "replace":
            operation = coordinator.register_replace(
                args.source, args.target, args.deadline
            )
            print(json.dumps({"registered": operation.op_id}))
        elif args.command == "balance":
            operation = coordinator.register_balance(args.deadline)
            print(json.dumps({"registered": operation.op_id}))
        elif args.command == "run":
            clock = SystemClock()
            link = SimLink(args.link_bps)
            budget = IoBudget(
                clock,
                link,
                business_baseline_bps=args.baseline_bps,
                headroom=Policy().business_write_headroom,
            )
            coordinator.io_budget = budget
            summary = coordinator.run_until_window_closes(args.max_steps)
            print(json.dumps(summary))
        elif args.command == "status":
            payload = {
                "operations": [
                    {
                        "op_id": op.op_id,
                        "type": op.op_type.value,
                        "state": op.state.value,
                        "chunks": {
                            chunk_id: state.value
                            for chunk_id, state in op.progress.items()
                        },
                    }
                    for op in coordinator.operations.values()
                ],
                "redundancy_ok": backend.redundancy_ok(coordinator.policy),
                "replace_records": coordinator.registry.all_records(),
            }
            print(json.dumps(payload, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
