"""1,000 fixed seeds, each with its own random fault schedule, checked after every event.

On a failure, the message gives the seed, the action history and a command
that replays the run in the terminal.
"""

import json
from collections import Counter

import pytest

from raftsim.api import replay
from raftsim.sim.actions import timed_to_json
from raftsim.sim.chaos import chaos_schedule
from raftsim.sim.config import NODE_COUNTS, Config
from raftsim.sim.invariants import InvariantViolation

SEEDS = range(1, 1001)
RUN_MS = 6000


@pytest.mark.seeds
def test_one_thousand_seeds() -> None:
    coverage: Counter[str] = Counter()
    for seed in SEEDS:
        nodes = NODE_COUNTS[seed % len(NODE_COUNTS)]
        config = Config(nodes=nodes, seed=seed)
        schedule = chaos_schedule(seed, nodes, RUN_MS)
        try:
            session = replay(config, schedule, RUN_MS, check=True)
        except InvariantViolation as violation:
            history = json.dumps([timed_to_json(a) for a in schedule])
            pytest.fail(
                f"seed {seed} ({nodes} nodes) broke {violation}\n"
                f"actions: {history}\n"
                f"replay:  uv run raftsim run --seed {seed} --nodes {nodes} --chaos "
                f"--until {RUN_MS} --check --all"
            )
        kinds = Counter(e.kind for e in session.sim.trace)
        for kind in ("leader", "commit", "step-down", "repair", "crash", "message-lost"):
            coverage[kind] += kinds[kind] > 0
        coverage["truncated"] += any(" deleted " in e.text for e in session.sim.trace)
    # The runs must actually exercise the hard paths, or passing proves little.
    for kind in ("leader", "commit", "step-down", "repair", "crash", "message-lost", "truncated"):
        assert coverage[kind] >= 100, f"only {coverage[kind]} runs had {kind}"
