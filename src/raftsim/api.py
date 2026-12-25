"""The interface the browser and the CLI share.

A `Session` owns one simulator. Each call returns a batch: the trace events
since the previous batch and a JSON-ready snapshot of the cluster. The browser
calls `handle()` with one JSON string and gets one back, so each round trip
crosses the Python/JavaScript boundary once, however many messages it covers.
"""

import json
import math
import shlex
from typing import Any

from raftsim.scenarios import SCENARIOS, ScenarioRun
from raftsim.sim.actions import TimedAction, action_from_json, timed_from_json, timed_to_json
from raftsim.sim.chaos import chaos_schedule
from raftsim.sim.config import Config, to_us
from raftsim.sim.invariants import InvariantChecker
from raftsim.sim.simulator import Simulator


class Session:
    def __init__(
        self,
        config: Config,
        check: bool = False,
        scenario: str | None = None,
        actions: list[TimedAction] | None = None,
    ) -> None:
        self.config = config
        self.sim = Simulator(config)
        self.checker = InvariantChecker().attach(self.sim) if check else None
        self.scenario = ScenarioRun(SCENARIOS[scenario], self.sim) if scenario else None
        if actions:
            self.sim.schedule(actions)
        self._reported = 0

    @classmethod
    def for_scenario(cls, scenario: str, seed: int | None = None, check: bool = False) -> Session:
        """A session that plays a guided scenario, on its own seed unless given one."""
        found = SCENARIOS.get(scenario)
        if found is None:
            raise ValueError(f"unknown scenario {scenario!r}")
        config = Config(nodes=found.nodes, seed=found.seed if seed is None else seed)
        return cls(config, check=check, scenario=scenario)

    def batch(self) -> dict[str, Any]:
        events = self.sim.trace[self._reported :]
        self._reported = len(self.sim.trace)
        return {
            "events": [e.to_json() for e in events],
            "snapshot": self.sim.snapshot(),
            "next_event_ms": self.sim.next_event_ms(),
            "scenario": None if self.scenario is None else self.scenario.to_json(),
        }

    def advance(self, to_ms: float) -> dict[str, Any]:
        self.advance_us(to_us(to_ms))
        return self.batch()

    def advance_us(self, time_us: int) -> None:
        if self.scenario is not None:
            self.scenario.advance(time_us)
        else:
            self.sim.advance_to(time_us)

    def step(self) -> dict[str, Any]:
        """Move on to the next moment anything happens: an event, a replayed action or a step."""
        due = self.sim.next_due_us()
        if due is not None:
            self.advance_us(due)
        return self.batch()

    def act(self, action: dict[str, Any]) -> dict[str, Any]:
        self.sim.apply(action_from_json(action))
        return self.batch()

    def history(self) -> list[dict[str, Any]]:
        return [timed_to_json(t) for t in self.sim.history]

    def command(self) -> str:
        """The CLI command that replays this run so far, with every safety check on."""
        until = math.ceil(self.sim.now / 1000)
        parts = [
            "raftsim run",
            f"--seed {self.config.seed}",
            f"--nodes {self.config.nodes}",
            f"--until {until}",
        ]
        if self.config.loss:
            parts.append(f"--loss {self.config.loss:g}")
        if self.sim.history:
            parts.append(f"--actions {shlex.quote(json.dumps(self.history()))}")
        return " ".join([*parts, "--check"])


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
    """Browser entry point.

    Requests: scenarios, create (optionally from a scenario), replay (from the start, with
    recorded actions applied as the run advances), advance, step, act, history.
    """
    try:
        req: dict[str, Any] = json.loads(request)
        op = req["op"]
        if op == "scenarios":
            result: Any = {"scenarios": [s.to_json() for s in SCENARIOS.values()]}
        elif op == "create":
            config = req.get("config", {})
            if req.get("scenario"):
                seed = config.get("seed")
                _browser.session = Session.for_scenario(
                    str(req["scenario"]), None if seed is None else int(seed)
                )
            else:
                _browser.session = Session(Config.from_json(config))
            result = _browser.session.batch()
        elif op == "replay":
            actions = [timed_from_json(a) for a in req["actions"]]
            _browser.session = Session(Config.from_json(req.get("config", {})), actions=actions)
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
                result = {
                    "config": _browser.session.config.to_json(),
                    "actions": _browser.session.history(),
                    "command": _browser.session.command(),
                }
            else:
                raise ValueError(f"unknown op {op!r}")
        return json.dumps({"ok": True, **result} if isinstance(result, dict) else {"ok": True})
    except (KeyError, TypeError, ValueError) as error:
        return json.dumps({"ok": False, "error": str(error)})
