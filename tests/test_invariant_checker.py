"""The checker itself: each safety property is caught when it breaks.

These tests corrupt a simulator's state by hand, so a checker that silently
checked nothing would fail them.
"""

from dataclasses import replace

import pytest

from raftsim.raft.messages import Command, LogEntry
from raftsim.raft.node import Role
from raftsim.sim.config import Config
from raftsim.sim.invariants import (
    ELECTION_SAFETY,
    LEADER_APPEND_ONLY,
    LEADER_COMPLETENESS,
    LOG_MATCHING,
    STATE_MACHINE_SAFETY,
    InvariantChecker,
    InvariantViolation,
)
from raftsim.sim.simulator import Simulator


def entry(term: int, value: str) -> LogEntry:
    return LogEntry(term, Command("x", value))


def setup() -> tuple[Simulator, InvariantChecker]:
    sim = Simulator(Config(nodes=3, seed=1))
    return sim, InvariantChecker().attach(sim)


def violated(checker: InvariantChecker, sim: Simulator) -> str:
    with pytest.raises(InvariantViolation) as caught:
        checker.check(sim)
    return caught.value.prop


def test_two_leaders_in_one_term() -> None:
    sim, checker = setup()
    sim.nodes[1] = replace(sim.nodes[1], role=Role.LEADER, current_term=2)
    checker.check(sim)
    sim.nodes[2] = replace(sim.nodes[2], role=Role.LEADER, current_term=2)
    assert violated(checker, sim) == ELECTION_SAFETY


def test_two_leaders_in_different_terms_are_allowed() -> None:
    sim, checker = setup()
    sim.nodes[1] = replace(sim.nodes[1], role=Role.LEADER, current_term=2)
    sim.nodes[2] = replace(sim.nodes[2], role=Role.LEADER, current_term=3)
    checker.check(sim)


def test_a_leader_rewriting_its_log() -> None:
    sim, checker = setup()
    sim.nodes[1] = replace(sim.nodes[1], role=Role.LEADER, current_term=2, log=(entry(2, "a"),))
    checker.check(sim)
    sim.nodes[1] = replace(sim.nodes[1], log=(entry(2, "b"),))
    assert violated(checker, sim) == LEADER_APPEND_ONLY


def test_logs_that_match_at_an_index_but_differ_before_it() -> None:
    sim, checker = setup()
    sim.nodes[1] = replace(sim.nodes[1], log=(entry(1, "a"), entry(2, "c")))
    sim.nodes[2] = replace(sim.nodes[2], log=(entry(1, "b"), entry(2, "c")))
    assert violated(checker, sim) == LOG_MATCHING


def test_a_later_leader_missing_a_committed_entry() -> None:
    sim, checker = setup()
    sim.nodes[1] = replace(sim.nodes[1], current_term=2, log=(entry(2, "a"),), commit_index=1)
    checker.check(sim)
    sim.nodes[2] = replace(sim.nodes[2], role=Role.LEADER, current_term=3, log=())
    assert violated(checker, sim) == LEADER_COMPLETENESS


def test_two_nodes_applying_different_commands_at_one_index() -> None:
    sim, checker = setup()
    sim.nodes[1] = replace(sim.nodes[1], log=(entry(1, "a"),), commit_index=1, last_applied=1)
    checker.check(sim)
    sim.nodes[2] = replace(sim.nodes[2], log=(entry(1, "b"),), commit_index=1, last_applied=1)
    assert violated(checker, sim) == STATE_MACHINE_SAFETY
