"""The interface the browser and the CLI share.

A `Session` owns one simulator. Each call returns a batch: the trace events
since the previous batch and a JSON-ready snapshot of the cluster. The browser
calls `handle()` with one JSON string and gets one back, so each round trip
crosses the Python/JavaScript boundary once, however many messages it covers.
"""

import json
from typing import Any

from raftsim.sim.actions import TimedAction, action_from_json, timed_from_json, timed_to_json
from raftsim.sim.chaos import chaos_schedule
from raftsim.sim.config import Config, to_us
from raftsim.sim.invariants import InvariantChecker
from raftsim.sim.simulator import Simulator


class Session:
    def __init__(self, config: Config, check: bool = False) -> None:
        self.config = config
        self.sim = Simulator(config)
        self.checker = InvariantChecker().attach(self.sim) if check else None
        self._reported = 0

    def batch(self) -> dict[str, Any]:
        events = self.sim.trace[self._reported :]
        self._reported = len(self.sim.trace)
        return {
            "events": [e.to_json() for e in events],
            "snapshot": self.sim.snapshot(),
            "next_event_ms": self.sim.next_event_ms(),
        }

    def advance(self, to_ms: float) -> dict[str, Any]:
        self.sim.advance_to(to_us(to_ms))
        return self.batch()

    def step(self) -> dict[str, Any]:
        self.sim.step()
        return self.batch()

    def act(self, action: dict[str, Any]) -> dict[str, Any]:
        self.sim.apply(action_from_json(action))
        return self.batch()

    def history(self) -> list[dict[str, Any]]:
        return [timed_to_json(t) for t in self.sim.history]


def replay(
    config: Config, actions: list[TimedAction], until_ms: float, check: bool = False
) -> Session:
    session = Session(config, check=check)
    session.sim.replay(actions, to_us(until_ms))
    return session


def chaos_run(config: Config, until_ms: float, check: bool = True) -> Session:
    """The fault schedule for `config.seed`, as used by the randomized tests."""
    return replay(config, chaos_schedule(config.seed, config.nodes, until_ms), until_ms, check)


class _Browser:
    """The one simulation the browser's worker is running."""

    session: Session | None = None


_browser = _Browser()


def handle(request: str) -> str:
    """Browser entry point. Requests: create, advance, step, act, history, replay."""
    try:
        req: dict[str, Any] = json.loads(request)
        op = req["op"]
        if op == "create":
            _browser.session = Session(Config.from_json(req.get("config", {})))
            result: Any = _browser.session.batch()
        elif op == "replay":
            actions = [timed_from_json(a) for a in req["actions"]]
            _browser.session = replay(
                Config.from_json(req.get("config", {})), actions, float(req["until_ms"])
            )
            result = _browser.session.batch()
        else:
            if _browser.session is None:
                raise ValueError("no simulation: send create first")
            if op == "advance":
                result = _browser.session.advance(float(req["to_ms"]))
            elif op == "step":
                result = _browser.session.step()
            elif op == "act":
                result = _browser.session.act(req["action"])
            elif op == "history":
                result = {"actions": _browser.session.history()}
            else:
                raise ValueError(f"unknown op {op!r}")
        return json.dumps({"ok": True, **result} if isinstance(result, dict) else {"ok": True})
    except (KeyError, TypeError, ValueError) as error:
        return json.dumps({"ok": False, "error": str(error)})
