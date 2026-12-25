"""Liveness: once every fault heals, a leader is elected and new commands commit in bounded time."""

import pytest

from raftsim.api import chaos_run
from raftsim.raft.node import NodeState, Role
from raftsim.sim.actions import ClientCommand
from raftsim.sim.chaos import heal_everything
from raftsim.sim.config import NODE_COUNTS, Config, to_us

# Simulated ms after healing. Elections take a few 150-300 ms timeouts at worst,
# and a leader may need to repair a follower's log one entry per round trip.
ELECTION_BOUND_MS = 3000
COMMIT_BOUND_MS = 1500


@pytest.mark.parametrize("seed", range(1, 151))
def test_a_healed_cluster_elects_a_leader_and_commits(seed: int) -> None:
    config = Config(nodes=NODE_COUNTS[seed % len(NODE_COUNTS)], seed=seed)
    session = chaos_run(config, 4000, check=True)
    sim = session.sim
    heal_everything(sim, config)
    healed = sim.now

    def settled_leader() -> NodeState | None:
        # Without PreVote, a node that bumped its term while cut off deposes the
        # first leader it hears from, so a leader is settled only when nobody's
        # term is ahead of its own.
        leader = sim.committing_leader()
        top = max(s.current_term for s in sim.nodes.values())
        return leader if leader is not None and leader.current_term == top else None

    # Election timers already running when the faults healed can still fire and
    # start one more election, so wait until the same leader has held for a full
    # election timeout: by then every leftover timer has been reset by its heartbeats.
    held_since: tuple[int, int, int] | None = None  # (leader, term, since)
    while True:
        assert sim.now - healed <= to_us(ELECTION_BOUND_MS), "no stable leader after healing"
        leader = settled_leader()
        if leader is None:
            held_since = None
        elif held_since is None or held_since[:2] != (leader.id, leader.current_term):
            held_since = (leader.id, leader.current_term, sim.now)
        elif sim.now - held_since[2] >= to_us(config.election_max_ms):
            break
        sim.advance_to(sim.now + to_us(5))

    sim.apply(ClientCommand(leader.id, "after", "heal"))
    index = len(sim.nodes[leader.id].log)
    asked = sim.now
    while sim.nodes[leader.id].commit_index < index:
        assert sim.now - asked <= to_us(COMMIT_BOUND_MS), "a command after healing did not commit"
        assert sim.nodes[leader.id].role is Role.LEADER, "a settled leader stepped down"
        sim.advance_to(sim.now + to_us(5))
