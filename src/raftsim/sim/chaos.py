"""Seeded fault schedules for the randomized tests and `raftsim run --chaos`.

A schedule is a list of timed actions (crashes, restarts, cut links,
partitions, packet loss and client commands) generated from its own seed, so
a failing run can be replayed exactly from the seed alone.
"""

import random

from raftsim.raft.messages import NodeId
from raftsim.sim.actions import (
    Action,
    ClientCommand,
    CutLink,
    Heal,
    KillNode,
    Partition,
    RestartNode,
    RestoreLink,
    SetLatency,
    SetLoss,
    TimedAction,
)
from raftsim.sim.config import Config, to_us
from raftsim.sim.simulator import Simulator

KEYS = ("x", "y", "z")


def chaos_schedule(
    seed: int, nodes: int, duration_ms: float, mean_gap_ms: float = 120
) -> list[TimedAction]:
    # Its own generator, so the schedule never shifts the simulator's random draws.
    rng = random.Random(f"chaos-{seed}")
    ids: list[NodeId] = list(range(1, nodes + 1))
    schedule: list[TimedAction] = []
    t = 0
    end = to_us(duration_ms)
    calm_at = rng.randint(to_us(800), to_us(2000))
    while True:
        t += rng.randint(to_us(10), to_us(2 * mean_gap_ms))
        if t >= end:
            return schedule
        if t >= calm_at:
            # Every second or two, undo every fault so the cluster can elect a leader
            # and commit, then let the faults start again.
            schedule += [TimedAction(t, a) for a in _calm(ids)]
            t += rng.randint(to_us(300), to_us(900))
            calm_at = t + rng.randint(to_us(800), to_us(2000))
            continue
        action = _random_action(rng, ids)
        if isinstance(action, ClientCommand):
            # A client that tries every server: followers reject it, a leader accepts it.
            schedule += [TimedAction(t, ClientCommand(n, action.key, action.value)) for n in ids]
        else:
            schedule.append(TimedAction(t, action))


def _calm(ids: list[NodeId]) -> list[Action]:
    actions: list[Action] = [RestartNode(n) for n in ids]
    actions += [RestoreLink(a, b) for a in ids for b in ids if a < b]
    actions += [Heal(), SetLoss(0.0)]
    return actions


def _random_action(rng: random.Random, ids: list[NodeId]) -> Action:
    roll = rng.random()
    node = rng.choice(ids)
    if roll < 0.50:
        return ClientCommand(node, rng.choice(KEYS), str(rng.randint(0, 99)))
    if roll < 0.58:
        return KillNode(node)
    if roll < 0.70:
        return RestartNode(node)
    if roll < 0.77:
        a, b = rng.sample(ids, 2)
        return CutLink(a, b)
    if roll < 0.84:
        a, b = rng.sample(ids, 2)
        return RestoreLink(a, b)
    if roll < 0.89:
        return Partition(tuple(sorted(rng.sample(ids, rng.randint(1, len(ids) - 1)))))
    if roll < 0.94:
        return Heal()
    if roll < 0.98:
        return SetLoss(rng.choice((0.0, 0.0, 0.05, 0.2, 0.5)))
    lo = rng.choice((1, 5, 10, 30))
    return SetLatency(lo, lo + rng.choice((0, 5, 10, 40)))


def heal_everything(sim: Simulator, config: Config) -> None:
    """Undo every fault: restart crashed nodes, reconnect the network, stop packet loss."""
    for node in sim.ids:
        sim.apply(RestartNode(node))
    for a, b in sorted(sim.cut):
        sim.apply(RestoreLink(a, b))
    sim.apply(Heal())
    sim.apply(SetLoss(0.0))
    sim.apply(SetLatency(config.latency_min_ms, config.latency_max_ms))
