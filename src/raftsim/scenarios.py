"""Guided scenarios: short scripted stories, each showing one idea from Raft.

A scenario is a list of steps. A step can wait (a fixed time, or until a
condition holds, such as "a leader exists"), then applies actions and a
caption. Targets are chosen when the step runs ("crash whoever leads"), so a
scenario works for any seed. The concrete actions, captions included, go into
the simulator's history like any visitor's, so a scenario run replays exactly
from its history without this module.
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from raftsim.raft.messages import NodeId
from raftsim.raft.node import Role
from raftsim.sim.actions import (
    Action,
    Caption,
    ClientCommand,
    Heal,
    KillNode,
    Partition,
    RestartNode,
)
from raftsim.sim.config import to_us
from raftsim.sim.simulator import Simulator


class Script:
    """What a scenario run has found out: the servers it named, and facts for its check."""

    def __init__(self) -> None:
        self.nodes: dict[str, NodeId] = {}
        self.words: dict[str, str] = {}
        self.facts: dict[str, Any] = {}

    def name(self, key: str, node: NodeId) -> NodeId:
        self.nodes[key] = node
        self.words[key] = f"S{node}"
        return node

    def note(self, key: str, value: object) -> None:
        self.words[key] = str(value)


type Condition = Callable[[Simulator, Script], bool]
type Actions = Callable[[Simulator, Script], list[Action]]
type Check = Callable[[Simulator, Script], list[str]]


@dataclass(frozen=True, slots=True)
class Step:
    say: str
    """The caption. `{name}` placeholders are filled from the script's words."""
    until: Condition | None = None
    wait_ms: float = 0
    """How long after the previous step to wait before checking `until`."""
    do: Actions | None = None
    """Runs when the step fires: names servers, records facts, returns the actions."""
    involves: tuple[str, ...] = ()
    """Named servers the caption is about, for highlighting."""


@dataclass(frozen=True, slots=True)
class Scenario:
    id: str
    title: str
    summary: str
    seed: int
    steps: tuple[Step, ...]
    check: Check
    """What should be true once every step has run: a list of what wasn't."""
    nodes: int = 5

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "title": self.title,
            "summary": self.summary,
            "nodes": self.nodes,
            "seed": self.seed,
            "steps": len(self.steps),
        }


class ScenarioRun:
    """Plays a scenario's steps on a simulator as it advances."""

    def __init__(self, scenario: Scenario, sim: Simulator) -> None:
        self.scenario = scenario
        self.sim = sim
        self.script = Script()
        self.index = 0
        self._last_us = sim.now

    @property
    def done(self) -> bool:
        return self.index == len(self.scenario.steps)

    def advance(self, limit_us: int) -> None:
        """Run the simulator up to `limit_us`, firing every step that comes due on the way."""
        self._fire_due(limit_us)
        self.sim.advance_to(limit_us)

    def _fire_due(self, limit_us: int) -> None:
        sim = self.sim
        while not self.done:
            step = self.scenario.steps[self.index]
            due = self._last_us + to_us(step.wait_ms)
            if due > limit_us:
                return
            if sim.now < due:
                sim.advance_to(due)
            while step.until is not None and not step.until(sim, self.script):
                after = sim.next_due_us()
                if after is None or after > limit_us:
                    return
                sim.advance_to(after)
            self._fire(step)

    def _fire(self, step: Step) -> None:
        actions = step.do(self.sim, self.script) if step.do else []
        nodes = tuple(self.script.nodes[k] for k in step.involves)
        self.sim.apply(Caption(step.say.format_map(self.script.words), nodes))
        for action in actions:
            self.sim.apply(action)
        self._last_us = self.sim.now
        self.index += 1

    def check(self) -> list[str]:
        return self.scenario.check(self.sim, self.script)

    def to_json(self) -> dict[str, Any]:
        return {**self.scenario.to_json(), "fired": self.index}


# -- conditions and helpers ------------------------------------------------------


def leader_id(sim: Simulator) -> NodeId | None:
    leader = sim.committing_leader()
    return None if leader is None else leader.id


def has_leader(sim: Simulator, _: Script) -> bool:
    return leader_id(sim) is not None


def new_leader(old: str) -> Condition:
    def condition(sim: Simulator, script: Script) -> bool:
        found = leader_id(sim)
        return found is not None and found != script.nodes[old]

    return condition


def applied(who: str, key: str, value: str) -> Condition:
    return lambda sim, script: sim.nodes[script.nodes[who]].kv.get(key) == value


def everyone_has(key: str, value: str) -> Condition:
    return lambda sim, _: all(s.kv.get(key) == value for i, s in sim.nodes.items() if sim.alive[i])


def logs_match(sim: Simulator, _: Script) -> bool:
    return len({s.log for i, s in sim.nodes.items() if sim.alive[i]}) == 1


def name_leader(script: Script, sim: Simulator, key: str) -> NodeId:
    found = leader_id(sim)
    assert found is not None, "only called once a leader exists"
    script.note("term", sim.nodes[found].current_term)
    return script.name(key, found)


def call_leader(key: str) -> Actions:
    """A step's `do` that names the current leader `key` (and its term) and does nothing else."""

    def do(sim: Simulator, script: Script) -> list[Action]:
        name_leader(script, sim, key)
        return []

    return do


def followers(sim: Simulator, leader: NodeId) -> list[NodeId]:
    return [i for i in sim.ids if i != leader]


def all_alive_kv(sim: Simulator, expected: dict[str, str]) -> list[str]:
    return [
        f"S{i} has {dict(s.kv)}, expected {expected}"
        for i, s in sim.nodes.items()
        if sim.alive[i] and dict(s.kv) != expected
    ]


# -- 1. electing a leader ------------------------------------------------------------


def _name_candidate(sim: Simulator, script: Script) -> list[Action]:
    candidate = min(i for i, s in sim.nodes.items() if s.role is Role.CANDIDATE)
    script.name("candidate", candidate)
    script.note("term", sim.nodes[candidate].current_term)
    return []


def _check_election(sim: Simulator, _: Script) -> list[str]:
    leaders = sim.leaders()
    if len(leaders) != 1:
        return [f"expected one leader, found {len(leaders)}"]
    leader = leaders[0]
    return [
        f"S{s.id} follows {s.leader_id} in term {s.current_term}"
        for s in sim.nodes.values()
        if s.id != leader.id and (s.leader_id != leader.id or s.current_term != leader.current_term)
    ]


ELECTION = Scenario(
    id="election",
    title="Electing a leader",
    summary="Election timeouts, votes and heartbeats: how a cluster with no leader picks one.",
    seed=3,
    steps=(
        Step(
            "Every server starts as a follower, waiting to hear from a leader. Each picks a "
            "random election timeout between 150 and 300 ms: watch the rings fill."
        ),
        Step(
            "{candidate}'s timer ran out first. It became a candidate for term {term}, voted "
            "for itself and asked the others for their votes.",
            until=lambda sim, _: any(
                s.role is Role.CANDIDATE for i, s in sim.nodes.items() if sim.alive[i]
            ),
            do=_name_candidate,
            involves=("candidate",),
        ),
        Step(
            "{leader} won votes from a majority, so it leads term {term}. It sends a heartbeat "
            "every 50 ms, and each one resets the followers' timers.",
            until=has_leader,
            do=call_leader("leader"),
            involves=("leader",),
        ),
        Step(
            "With heartbeats arriving, no follower times out: one leader, one term, until "
            "something fails. Try crashing {leader}.",
            wait_ms=400,
            involves=("leader",),
        ),
    ),
    check=_check_election,
)


# -- 2. surviving a leader crash -------------------------------------------------------


def _crash_first_write(sim: Simulator, script: Script) -> list[Action]:
    old = name_leader(script, sim, "old")
    script.facts["old_term"] = sim.nodes[old].current_term
    return [ClientCommand(old, "x", "1")]


def _check_crash(sim: Simulator, script: Script) -> list[str]:
    problems = all_alive_kv(sim, {"x": "2"})
    old, new = script.nodes["old"], script.nodes["new"]
    if old == new or sim.nodes[new].current_term <= script.facts["old_term"]:
        problems.append("the new leader should be another server, in a later term")
    if not sim.alive[old]:
        problems.append("the old leader should be running again")
    return problems


LEADER_CRASH = Scenario(
    id="leader-crash",
    title="Surviving a leader crash",
    summary="The leader dies after a write commits. A new one is elected, and the write survives.",
    seed=5,
    steps=(
        Step(
            "{old} leads term {term}. A client sends it SET x 1; {old} adds it to its log and "
            "sends it to the followers.",
            until=has_leader,
            do=_crash_first_write,
            involves=("old",),
        ),
        Step(
            "A majority stored the entry, so {old} committed it and applied x = 1. Raft "
            "promises a committed entry is never lost.",
            until=applied("old", "x", "1"),
            involves=("old",),
        ),
        Step(
            "Now {old} crashes. The followers stop getting heartbeats, and their election "
            "timers run on.",
            wait_ms=100,
            do=lambda sim, script: [KillNode(script.nodes["old"])],
            involves=("old",),
        ),
        Step(
            "{new}'s timer ran out first and it won term {term}. Servers only vote for a "
            "candidate whose log is at least as up to date as theirs, so {new} must have x = 1.",
            until=new_leader("old"),
            do=call_leader("new"),
            involves=("new",),
        ),
        Step(
            "{new} takes writes now: a client sends SET x 2.",
            wait_ms=30,
            do=lambda sim, script: [ClientCommand(script.nodes["new"], "x", "2")],
            involves=("new",),
        ),
        Step(
            "x = 2 is committed. {old} restarts as a follower; it hears from {new}, moves to "
            "term {term} and catches up.",
            until=applied("new", "x", "2"),
            do=lambda sim, script: [RestartNode(script.nodes["old"])],
            involves=("old", "new"),
        ),
        Step(
            "Done: every server has x = 2. The crash cost an election, not data.",
            until=everyone_has("x", "2"),
        ),
    ),
    check=_check_crash,
)


# -- 3. a network partition ----------------------------------------------------------------


def _split(sim: Simulator, script: Script) -> list[Action]:
    old = name_leader(script, sim, "old")
    script.facts["old_term"] = sim.nodes[old].current_term
    buddy = script.name("buddy", followers(sim, old)[0])
    return [Partition((old, buddy))]


def _majority_leader(sim: Simulator, script: Script) -> bool:
    found = leader_id(sim)
    return found is not None and found not in (script.nodes["old"], script.nodes["buddy"])


def _healed(sim: Simulator, script: Script) -> bool:
    old, new = sim.nodes[script.nodes["old"]], sim.nodes[script.nodes["new"]]
    return old.log == new.log and old.kv.get("x") == "2"


def _check_partition(sim: Simulator, _: Script) -> list[str]:
    problems = all_alive_kv(sim, {"x": "2"})
    if not logs_match(sim, Script()):
        problems.append("the logs should match after the partition heals")
    if any(str(e.command) == "SET x 1" for s in sim.nodes.values() for e in s.log):
        problems.append("the minority's SET x 1 should have been deleted")
    return problems


PARTITION = Scenario(
    id="partition",
    title="A network partition",
    summary="The network splits. The old leader is stranded in the minority, the majority elects "
    "another, and healing settles it.",
    seed=8,
    steps=(
        Step(
            "{old} leads term {term}. Then the network splits: {old} and {buddy} on one side, "
            "the other three on the other.",
            until=has_leader,
            do=_split,
            involves=("old", "buddy"),
        ),
        Step(
            "A client sends SET x 1 to {old}. {old} still thinks it leads, but with 2 of 5 "
            "servers it can never reach a majority, so the write can't commit.",
            wait_ms=30,
            do=lambda sim, script: [ClientCommand(script.nodes["old"], "x", "1")],
            involves=("old",),
        ),
        Step(
            "On the other side no heartbeats arrive. {new} times out and wins term {term} with "
            "three votes. For now there are two leaders, in different terms.",
            until=_majority_leader,
            do=call_leader("new"),
            involves=("new", "old"),
        ),
        Step(
            "A client sends SET x 2 to {new}, which can commit it: three of five is a majority.",
            do=lambda sim, script: [ClientCommand(script.nodes["new"], "x", "2")],
            involves=("new",),
        ),
        Step(
            "x = 2 is committed. Now the partition heals: {old} hears from {new}, sees the "
            "higher term and steps down.",
            until=applied("new", "x", "2"),
            do=lambda sim, script: [Heal()],
            involves=("old", "new"),
        ),
        Step(
            "{old}'s SET x 1 conflicted with {new}'s log, so it was deleted. That breaks no "
            "promise: it was never committed, so no client was told it succeeded.",
            until=_healed,
            involves=("old",),
        ),
    ),
    check=_check_partition,
)


# -- 4. losing a majority ---------------------------------------------------------------------


def _strand(sim: Simulator, script: Script) -> list[Action]:
    lead = name_leader(script, sim, "lead")
    gone = followers(sim, lead)[:3]
    for key, node in zip(("f1", "f2", "f3"), gone, strict=True):
        script.name(key, node)
    return [KillNode(n) for n in gone]


def _record_blocked(sim: Simulator, script: Script) -> list[Action]:
    script.facts["blocked"] = sim.nodes[script.nodes["lead"]].commit_index == 0
    return []


def _check_majority(sim: Simulator, script: Script) -> list[str]:
    problems = []
    if not script.facts.get("blocked"):
        problems.append("the write should not commit while only two servers run")
    for key in ("lead", "f1"):
        if sim.nodes[script.nodes[key]].kv.get("x") != "1":
            problems.append(f"{script.words[key]} should have applied x = 1")
    return problems


NO_MAJORITY = Scenario(
    id="no-majority",
    title="Losing a majority",
    summary="With too few servers, writes wait instead of risking a wrong answer.",
    seed=12,
    steps=(
        Step(
            "{lead} leads term {term}. Then three of its four followers crash: {f1}, {f2} "
            "and {f3}.",
            until=has_leader,
            do=_strand,
            involves=("lead", "f1", "f2", "f3"),
        ),
        Step(
            "A client sends SET x 1. {lead} and the one follower left store it, but 2 of 5 is "
            "not a majority, so it can't commit.",
            wait_ms=30,
            do=lambda sim, script: [ClientCommand(script.nodes["lead"], "x", "1")],
            involves=("lead",),
        ),
        Step(
            "600 ms on, still nothing is committed, and it won't be like this. Raft stops "
            "taking writes rather than risk losing one.",
            wait_ms=600,
            do=_record_blocked,
            involves=("lead",),
        ),
        Step(
            "{f1} restarts. With it, three servers can hold the entry.",
            do=lambda sim, script: [RestartNode(script.nodes["f1"])],
            involves=("f1",),
        ),
        Step(
            "{lead} sent the entry to {f1}, making a majority, so x = 1 is committed and applied.",
            until=applied("lead", "x", "1"),
            involves=("lead", "f1"),
        ),
    ),
    check=_check_majority,
)


# -- 5. repairing a follower's log -------------------------------------------------------------


def _first_write(sim: Simulator, script: Script) -> list[Action]:
    lead = name_leader(script, sim, "lead")
    return [ClientCommand(lead, "x", "1")]


def _crash_follower(sim: Simulator, script: Script) -> list[Action]:
    lagging = script.name("lagging", followers(sim, script.nodes["lead"])[0])
    return [KillNode(lagging)]


def _caught_up(sim: Simulator, script: Script) -> bool:
    new, lagging = sim.nodes[script.nodes["new"]], sim.nodes[script.nodes["lagging"]]
    return lagging.log == new.log


def _restart_lagging(sim: Simulator, script: Script) -> list[Action]:
    script.facts["repair_from"] = len(sim.trace)
    return [RestartNode(script.nodes["lagging"])]


def _check_repair(sim: Simulator, script: Script) -> list[str]:
    problems = all_alive_kv(sim, {"x": "1", "y": "2", "z": "3", "w": "4"})
    if not logs_match(sim, Script()):
        problems.append("every log should match")
    if not any(e.kind == "repair" for e in sim.trace[script.facts["repair_from"] :]):
        problems.append("the new leader should have backed off to repair the lagging log")
    return problems


LOG_REPAIR = Scenario(
    id="log-repair",
    title="Repairing a follower's log",
    summary="A follower misses writes. A new leader finds where their logs agree and fills it in.",
    seed=21,
    steps=(
        Step(
            "{lead} leads term {term} and copies SET x 1 to every server.",
            until=has_leader,
            do=_first_write,
            involves=("lead",),
        ),
        Step(
            "Every server has x = 1. Then {lagging} crashes.",
            until=everyone_has("x", "1"),
            do=_crash_follower,
            involves=("lagging",),
        ),
        Step(
            "Two more writes, SET y 2 and SET z 3, commit on the four servers still running. "
            "{lagging} misses both.",
            wait_ms=30,
            do=lambda sim, script: [
                ClientCommand(script.nodes["lead"], "y", "2"),
                ClientCommand(script.nodes["lead"], "z", "3"),
            ],
            involves=("lead", "lagging"),
        ),
        Step(
            "Then {lead} crashes as well, leaving three of five running.",
            until=lambda sim, script: sim.nodes[script.nodes["lead"]].commit_index >= 3,
            do=lambda sim, script: [KillNode(script.nodes["lead"])],
            involves=("lead",),
        ),
        Step(
            "{new} wins term {term}. A new leader starts out assuming every follower's log "
            "matches its own, so it will send {lagging} only what comes after index 3.",
            until=new_leader("lead"),
            do=call_leader("new"),
            involves=("new", "lagging"),
        ),
        Step(
            "{lagging} restarts with only entry 1. It rejects {new}'s AppendEntries, which say "
            "the new entries follow entry 3, because it has no entry 3. {new} backs off and "
            "tries one index earlier.",
            do=_restart_lagging,
            involves=("lagging", "new"),
        ),
        Step(
            "At index 1 the logs agree, so {lagging} accepts entries 2 and 3 and is caught up: "
            "one step back per rejection.",
            until=_caught_up,
            involves=("lagging", "new"),
        ),
        Step(
            "Finally {lead} restarts, and a client sends SET w 4 to {new}. A leader only "
            "counts copies of entries from its own term, so y and z become committed on every "
            "server once w, from term {term}, reaches a majority.",
            do=lambda sim, script: [
                RestartNode(script.nodes["lead"]),
                ClientCommand(script.nodes["new"], "w", "4"),
            ],
            involves=("lead", "new"),
        ),
        Step(
            "Done: five identical logs, with x, y, z and w applied on every server.",
            until=lambda sim, script: (
                logs_match(sim, script) and everyone_has("w", "4")(sim, script)
            ),
        ),
    ),
    check=_check_repair,
)


SCENARIOS: dict[str, Scenario] = {
    s.id: s for s in (ELECTION, LEADER_CRASH, PARTITION, NO_MAJORITY, LOG_REPAIR)
}
