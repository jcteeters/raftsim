"""raftsim run: replay a seed (and optional actions) in the terminal and print the trace.

Examples:
    raftsim run --seed 7 --until 1500
    raftsim run --seed 7 --until 4000 --actions '[{"time_us": 900000, "type": "kill", "node": 1}]'
    raftsim run --seed 123 --chaos --until 8000 --check
"""

import argparse
import json
import sys
from pathlib import Path

from raftsim.api import chaos_run, replay
from raftsim.sim.actions import timed_from_json
from raftsim.sim.config import NODE_COUNTS, Config
from raftsim.sim.invariants import InvariantViolation


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raftsim", description="Raft consensus simulator")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="run a seed and print the event trace")
    run.add_argument("--seed", type=int, default=1)
    run.add_argument("--nodes", type=int, default=5, choices=NODE_COUNTS)
    run.add_argument("--until", type=float, default=2000, help="simulated ms to run (default 2000)")
    run.add_argument("--loss", type=float, default=0.0, help="packet loss, 0 to 1")
    run.add_argument("--actions", help="action history as JSON, or @file.json")
    run.add_argument("--chaos", action="store_true", help="apply the seed's random fault schedule")
    run.add_argument(
        "--check", action="store_true", help="check Raft's safety properties after every event"
    )
    run.add_argument(
        "--all", action="store_true", help="also print every message sent and delivered"
    )
    args = parser.parse_args(argv)

    config = Config(nodes=args.nodes, seed=args.seed, loss=args.loss)
    try:
        if args.chaos:
            session = chaos_run(config, args.until, check=args.check)
        else:
            raw = args.actions or "[]"
            text = Path(raw[1:]).read_text(encoding="utf-8") if raw.startswith("@") else raw
            actions = [timed_from_json(a) for a in json.loads(text)]
            session = replay(config, actions, args.until, check=args.check)
    except InvariantViolation as violation:
        print(f"INVARIANT VIOLATED: {violation}", file=sys.stderr)
        return 1

    for event in session.sim.trace:
        if args.all or not event.detail:
            print(event.line())
    print(f"\n{session.sim.status()['summary']}")
    if session.checker is not None:
        print(f"All five safety properties held across {session.checker.checks:,} checks.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
