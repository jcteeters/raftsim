"""Guided scenarios, replays from the start, and the replay command."""

import contextlib
import io
import json
import shlex

import pytest

from raftsim import cli
from raftsim.api import Session, handle, replay
from raftsim.scenarios import SCENARIOS
from raftsim.sim.actions import (
    Caption,
    ClientCommand,
    KillNode,
    TimedAction,
    action_from_json,
    action_to_json,
)
from raftsim.sim.config import Config, to_us

SEEDS = [None, *range(40)]


def finished(scenario: str, seed: int | None) -> Session:
    session = Session.for_scenario(scenario, seed, check=True)
    session.advance_us(to_us(5000))
    return session


@pytest.mark.parametrize("scenario", SCENARIOS)
@pytest.mark.parametrize("seed", SEEDS)
def test_each_scenario_reaches_its_outcome(scenario: str, seed: int | None) -> None:
    session = finished(scenario, seed)
    assert session.scenario is not None
    assert session.scenario.done, f"stuck at step {session.scenario.index} (seed {seed})"
    assert session.scenario.check() == []


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_a_scenario_run_replays_from_its_history(scenario: str) -> None:
    session = finished(scenario, None)
    again = replay(session.config, list(session.sim.history), 5000, check=True)
    assert [e.line() for e in again.sim.trace] == [e.line() for e in session.sim.trace]


def test_scenarios_caption_every_step() -> None:
    for scenario in SCENARIOS.values():
        session = finished(scenario.id, None)
        captions = [e for e in session.sim.trace if e.kind == "caption"]
        assert len(captions) == len(scenario.steps)
        assert all("{" not in e.text for e in captions)


def recorded_run() -> Session:
    session = Session(Config(seed=9))
    session.advance(400)
    session.act({"type": "command", "node": 1, "key": "x", "value": "1"})
    session.act({"type": "kill", "node": 2})
    session.advance(900)
    session.act({"type": "partition", "group": [1, 3]})
    session.advance(1500)
    session.act({"type": "heal"})
    session.advance(2500)
    return session


def test_a_replay_from_the_start_matches_in_small_advances_and_steps() -> None:
    original = recorded_run()
    actions = list(original.sim.history)

    chunked = Session(original.config, actions=actions)
    t = 0.0
    while t < 2500:
        t = min(2500, t + 7.3)
        chunked.advance(t)

    stepped = Session(original.config, actions=actions)
    while stepped.sim.now < to_us(2500):
        stepped.step()
    stepped.advance(2500)

    expected = [e.line() for e in original.sim.trace]
    assert [e.line() for e in chunked.sim.trace] == expected
    assert [e.line() for e in stepped.sim.trace][: len(expected)] == expected


def test_a_replay_records_the_same_history() -> None:
    original = recorded_run()
    again = Session(original.config, actions=list(original.sim.history))
    again.advance(2500)
    assert again.sim.history == original.sim.history


def test_actions_due_later_wait_without_running_events_past_them() -> None:
    session = Session(Config(seed=2), actions=[TimedAction(to_us(500), KillNode(1))])
    session.advance(499.9)
    assert session.sim.alive[1]
    session.advance(500)
    assert not session.sim.alive[1]


def test_the_replay_command_reproduces_the_run() -> None:
    original = recorded_run()
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = cli.main(shlex.split(original.command())[1:])
    assert code == 0
    printed = out.getvalue()
    assert "All five safety properties held" in printed
    assert original.sim.status()["summary"] in printed


def test_captions_convert_to_json_and_back() -> None:
    caption = Caption("S1 leads term 2, and S2 can't vote", (1, 2))
    assert action_from_json(action_to_json(caption)) == caption
    assert action_from_json({"type": "caption", "text": "hi"}) == Caption("hi")


def test_the_browser_api_lists_and_starts_scenarios() -> None:
    listed = json.loads(handle(json.dumps({"op": "scenarios"})))
    assert [s["id"] for s in listed["scenarios"]] == list(SCENARIOS)
    started = json.loads(handle(json.dumps({"op": "create", "scenario": "partition"})))
    assert started["scenario"]["fired"] == 0 and started["snapshot"]["seed"] == 8
    later = json.loads(handle(json.dumps({"op": "advance", "to_ms": 3000})))
    assert later["scenario"]["fired"] == later["scenario"]["steps"]
    bad = json.loads(handle(json.dumps({"op": "create", "scenario": "nope"})))
    assert bad == {"ok": False, "error": "unknown scenario 'nope'"}


def test_the_browser_api_replays_from_the_start() -> None:
    handle(json.dumps({"op": "create", "config": {"seed": 4}}))
    handle(json.dumps({"op": "advance", "to_ms": 300}))
    handle(
        json.dumps(
            {"op": "act", "action": action_to_json(ClientCommand(1, "x", "1"))},
        )
    )
    handle(json.dumps({"op": "advance", "to_ms": 800}))
    history = json.loads(handle(json.dumps({"op": "history"})))
    assert history["command"].startswith("raftsim run --seed 4 --nodes 5 --until 800 --actions ")
    started = json.loads(
        handle(
            json.dumps({"op": "replay", "config": history["config"], "actions": history["actions"]})
        )
    )
    assert started["snapshot"]["time_ms"] == 0
    replayed = json.loads(handle(json.dumps({"op": "advance", "to_ms": 800})))
    assert any(e["text"] == "A client sent SET x 1 to S1" for e in replayed["events"])
