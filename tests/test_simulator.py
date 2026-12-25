"""The simulator: elections, the network, crashes, the status banner and determinism."""

import hashlib
import os
import subprocess
import sys

import pytest

from raftsim.api import Session, chaos_run, replay
from raftsim.raft.node import Role
from raftsim.sim.actions import ClientCommand, CutLink, KillNode, Partition, RestartNode
from raftsim.sim.config import NODE_COUNTS, Config, to_us
from raftsim.sim.invariants import InvariantChecker
from raftsim.sim.simulator import MESSAGE_LOST, MESSAGE_SENT, Simulator


def checked(config: Config) -> Simulator:
    sim = Simulator(config)
    InvariantChecker().attach(sim)
    return sim


def run_until_leader(sim: Simulator, limit_ms: float = 3000) -> int:
    while sim.now < to_us(limit_ms):
        sim.advance_to(sim.now + to_us(5))
        leaders = sim.leaders()
        if leaders and sim.committing_leader() is not None:
            return leaders[0].id
    raise AssertionError("no leader elected")


@pytest.mark.parametrize("nodes", NODE_COUNTS)
def test_a_fresh_cluster_elects_one_leader(nodes: int) -> None:
    sim = checked(Config(nodes=nodes, seed=3))
    leader = run_until_leader(sim, 1000)
    sim.advance_to(sim.now + to_us(500))
    assert [s.id for s in sim.leaders()] == [leader]
    followers = [s for s in sim.nodes.values() if s.id != leader]
    assert all(s.role is Role.FOLLOWER and s.leader_id == leader for s in followers)


def test_killing_the_leader_elects_a_new_one_in_a_later_term() -> None:
    sim = checked(Config(seed=4))
    old = run_until_leader(sim)
    term = sim.nodes[old].current_term
    sim.apply(KillNode(old))
    new = run_until_leader(sim, 5000)
    assert new != old and sim.nodes[new].current_term > term


def test_commands_commit_on_every_node_and_survive_a_restart() -> None:
    sim = checked(Config(seed=5))
    leader = run_until_leader(sim)
    sim.apply(ClientCommand(leader, "x", "5"))
    sim.advance_to(sim.now + to_us(300))
    assert all(dict(s.kv) == {"x": "5"} for s in sim.nodes.values())
    follower = next(i for i in sim.ids if i != leader)
    sim.apply(KillNode(follower))
    sim.apply(RestartNode(follower))
    assert dict(sim.nodes[follower].kv) == {} and len(sim.nodes[follower].log) == 1
    sim.advance_to(sim.now + to_us(300))
    assert dict(sim.nodes[follower].kv) == {"x": "5"}


def test_a_follower_rejects_a_command_and_points_to_the_leader() -> None:
    sim = checked(Config(seed=6))
    leader = run_until_leader(sim)
    sim.advance_to(sim.now + to_us(100))  # long enough for every follower to hear a heartbeat
    follower = next(i for i in sim.ids if i != leader)
    sim.apply(ClientCommand(follower, "x", "1"))
    assert sim.trace[-1].text.endswith(f"it isn't the leader; try S{leader}")
    assert all(len(s.log) == 0 for s in sim.nodes.values())


def test_message_details_carry_entry_counts_and_answers() -> None:
    sim = checked(Config(seed=5))
    leader = run_until_leader(sim)
    start = len(sim.trace)
    sim.apply(ClientCommand(leader, "x", "5"))
    sim.advance_to(sim.now + to_us(100))
    sent = [e.message for e in sim.trace[start:] if e.kind == MESSAGE_SENT and e.message]
    appends = [m for m in sent if m["kind"] == "append"]
    replies = [m for m in sent if m["kind"] == "append-reply"]
    assert appends and all(m["entries"] == 1 and m["ok"] is None for m in appends)
    assert replies and all(m["entries"] == 0 and m["ok"] is True for m in replies)


def test_cutting_a_link_loses_messages_on_it_at_the_cut() -> None:
    sim = checked(Config(seed=7))
    leader = run_until_leader(sim)
    peer = next(i for i in sim.ids if i != leader)
    sim.apply(CutLink(leader, peer))
    sim.advance_to(sim.now + to_us(200))
    lost = [e for e in sim.trace if e.kind == MESSAGE_LOST and set(e.nodes) == {leader, peer}]
    assert lost
    for event in lost:
        assert event.message is not None
        sent, arrive, at = (
            event.message["sent_ms"],
            event.message["arrive_ms"],
            event.message["lost_ms"],
        )
        assert sent <= at < arrive


def test_messages_to_a_crashed_node_are_lost_when_they_arrive() -> None:
    sim = checked(Config(seed=8))
    leader = run_until_leader(sim)
    peer = next(i for i in sim.ids if i != leader)
    sim.apply(KillNode(peer))
    sim.advance_to(sim.now + to_us(120))
    lost = [e for e in sim.trace if e.kind == MESSAGE_LOST and e.nodes == (leader, peer)]
    assert lost and all(e.message and e.message["loss_reason"] == "node-down" for e in lost)


def test_a_minority_leader_keeps_its_old_term_and_cannot_commit() -> None:
    sim = checked(Config(seed=9))
    old = run_until_leader(sim)
    sim.apply(Partition((old, next(i for i in sim.ids if i != old))))
    sim.apply(ClientCommand(old, "x", "lost"))
    sim.advance_to(sim.now + to_us(1500))
    status = sim.status()
    terms = {entry["id"]: entry["term"] for entry in status["leaders"]}
    assert old in terms and len(terms) == 2
    new = status["committing_leader"]
    assert new != old and terms[new] > terms[old]
    assert sim.nodes[old].commit_index < len(sim.nodes[old].log)
    assert "still thinks it leads" in status["summary"]


def test_status_reports_lost_quorum() -> None:
    sim = checked(Config(nodes=3, seed=10))
    run_until_leader(sim)
    sim.apply(KillNode(1))
    sim.apply(KillNode(2))
    sim.advance_to(sim.now + to_us(1000))
    status = sim.status()
    assert not status["majority_connected"] and not status["can_commit"]


def test_status_says_whether_an_election_is_running() -> None:
    sim = checked(Config(seed=11))
    assert "waiting for a server's election timer" in sim.status()["summary"]
    while not any(s.role is Role.CANDIDATE for s in sim.nodes.values()):
        sim.step()
    assert "an election is under way" in sim.status()["summary"]


def trace_lines(session: Session) -> list[str]:
    return [e.line() for e in session.sim.trace]


def test_same_seed_and_actions_give_the_same_run() -> None:
    a = chaos_run(Config(seed=11), 4000, check=False)
    b = chaos_run(Config(seed=11), 4000, check=False)
    assert trace_lines(a) == trace_lines(b)
    assert a.sim.snapshot() == b.sim.snapshot()
    assert trace_lines(chaos_run(Config(seed=12), 4000, check=False)) != trace_lines(a)


def test_a_recorded_history_replays_exactly() -> None:
    # Mix stepping one event at a time, advancing and acting, as the browser does.
    live = Session(Config(seed=13))
    for _ in range(40):
        live.step()
    live.act({"type": "kill", "node": 2})
    for _ in range(7):
        live.step()
    live.act({"type": "command", "node": 1, "key": "x", "value": "1"})
    live.advance(900)
    live.act({"type": "partition", "group": [1, 2]})
    live.advance(1800)
    live.act({"type": "restart", "node": 2})
    live.act({"type": "heal"})
    live.advance(2500)
    copy = replay(Config(seed=13), list(live.sim.history), 2500)
    assert trace_lines(copy) == trace_lines(live)
    assert copy.sim.snapshot() == live.sim.snapshot()


def test_the_trace_does_not_depend_on_pythonhashseed() -> None:
    digests = set()
    for hash_seed in ("0", "1", "4242"):
        env = {**os.environ, "PYTHONHASHSEED": hash_seed}
        out = subprocess.run(
            [
                sys.executable,
                "-m",
                "raftsim.cli",
                "run",
                "--seed",
                "21",
                "--chaos",
                "--until",
                "3000",
                "--all",
            ],
            env=env,
            capture_output=True,
            check=True,
        ).stdout
        digests.add(hashlib.sha256(out).hexdigest())
    assert len(digests) == 1
