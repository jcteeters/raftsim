"""Hypothesis: random fault sequences never break Raft's safety properties.

Each example is a cluster size, a seed and a list of (gap, actions) steps. The
simulator runs with the invariant checker attached, so any violation fails at
the event that caused it, and Hypothesis shrinks the steps to a small case.
"""

from hypothesis import HealthCheck, given, note, settings
from hypothesis import strategies as st

from raftsim.api import replay
from raftsim.sim.actions import (
    Action,
    ClientCommand,
    CutLink,
    Heal,
    KillNode,
    Partition,
    RestartNode,
    RestoreLink,
    SetLoss,
    TimedAction,
    timed_to_json,
)
from raftsim.sim.config import NODE_COUNTS, Config, to_us

type Example = tuple[int, int, list[TimedAction]]


@st.composite
def examples(draw: st.DrawFn) -> Example:
    nodes = draw(st.sampled_from(NODE_COUNTS))
    node = st.integers(1, nodes)
    pair = st.tuples(node, node).filter(lambda p: p[0] != p[1])
    command = st.tuples(st.sampled_from(("x", "y")), st.sampled_from(("1", "2", "3")))
    one: st.SearchStrategy[list[Action]] = st.one_of(
        node.map(lambda n: [KillNode(n)]),
        node.map(lambda n: [RestartNode(n)]),
        pair.map(lambda p: [CutLink(*p)]),
        pair.map(lambda p: [RestoreLink(*p)]),
        st.lists(node, min_size=1, max_size=nodes - 1, unique=True).map(
            lambda g: [Partition(tuple(sorted(g)))]
        ),
        st.just([Heal()]),
        st.sampled_from((0.0, 0.1, 0.5)).map(lambda r: [SetLoss(r)]),
        # A command to one node, or to every node (the leader accepts it, the rest refuse).
        st.tuples(node, command).map(lambda c: [ClientCommand(c[0], *c[1])]),
        command.map(lambda c: [ClientCommand(n, *c) for n in range(1, nodes + 1)]),
    )
    steps = draw(st.lists(st.tuples(st.integers(0, 400), one), max_size=40))
    seed = draw(st.integers(0, 2**31))
    schedule: list[TimedAction] = []
    t = 0
    for gap_ms, actions in steps:
        t += to_us(gap_ms)
        schedule += [TimedAction(t, a) for a in actions]
    return nodes, seed, schedule


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(examples())
def test_random_faults_never_break_safety(example: Example) -> None:
    nodes, seed, schedule = example
    note(f"nodes={nodes} seed={seed} actions={[timed_to_json(a) for a in schedule]}")
    end_ms = (schedule[-1].time_us / 1000 if schedule else 0) + 1500
    replay(Config(nodes=nodes, seed=seed), schedule, end_ms, check=True)
