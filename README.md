# raftsim

Raft consensus written from scratch in Python: a deterministic Raft core that follows Figure 2 of the Raft paper, a discrete-event simulator with a seeded network, five guided scenarios, a CLI, and a test suite that checks Raft's safety properties after every event. The same package runs in the browser through [Pyodide](https://pyodide.org), where you can watch the cluster elect leaders, crash servers, cut links and split the network.

**Live demo:** https://cs-projects-omega.vercel.app/projects/raft (goes live when the page is deployed)

- 3, 5 or 7 servers, with every message drawn in flight and lost messages shown where they're lost
- Crash and restart servers, cut links, split the network, change latency and packet loss, send `SET key value`
- Every server's log, its Raft state, and a plain-English feed of what happened and why
- Guided scenarios: electing a leader, surviving a leader crash, a network partition, losing a majority, repairing a follower's log
- Every run is replayable from its seed and actions, in the browser and in the terminal

## Quick start

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.14).

```sh
uv sync
uv run raftsim run --seed 7 --until 1500             # print what happened, in plain English
uv run raftsim run --seed 7 --until 1500 --all       # every message sent and delivered too
uv run raftsim run --seed 42 --chaos --until 6000 --check   # random faults, safety checked after every event
uv run pytest                                        # the whole test suite (about a minute)
```

A run with actions, as the page's "Copy CLI command" button gives it:

```sh
uv run raftsim run --seed 9 --nodes 5 --until 2000 --check \
  --actions '[{"time_us": 400000, "type": "kill", "node": 1}, {"time_us": 900000, "type": "restart", "node": 1}]'
```

`--actions` also takes `@file.json`. Action types: `kill`, `restart`, `cut`, `restore`, `partition`, `heal`, `command`, `latency`, `loss`, `caption`.

## Architecture

```mermaid
flowchart LR
    subgraph Python["raftsim (Python, standard library only)"]
        node["raft/node.py<br/>pure state machine:<br/>step(state, event) → state, effects"]
        sim["sim/simulator.py<br/>event queue, seeded network,<br/>timers, crashes, replays"]
        inv["sim/invariants.py<br/>five safety properties"]
        scen["scenarios.py<br/>guided steps"]
        api["api.py<br/>Session: JSON batches"]
        cli["cli.py"]
        sim --> node
        inv -. observes .-> sim
        scen --> sim
        api --> sim
        api --> scen
        cli --> api
    end
    subgraph Browser
        page["Page (React + SVG)<br/>draws, handles input"]
        worker["Web Worker<br/>Pyodide 314"]
        page -- "JSON request" --> worker
        worker -- "events + snapshot" --> page
    end
    worker -- "handle(json)" --> api
```

| Module | What it does |
| --- | --- |
| `raft/messages.py` | RequestVote, AppendEntries and their replies, log entries, commands |
| `raft/node.py` | One server as a pure function: `step(state, event)` returns the new state, the effects (messages, timer changes, client replies) and notes for narration. No I/O, no clock, no randomness. |
| `sim/simulator.py` | The discrete-event simulator: a `heapq` ordered by (time, insertion order), integer microseconds, one injected `random.Random(seed)`, message latency and loss, crashes, cut links and partitions, and replays of recorded actions |
| `sim/invariants.py` | Checks Election Safety, Leader Append-Only, Log Matching, Leader Completeness and State Machine Safety after every event and action |
| `sim/narrate.py` | Turns notes into plain English ("S3 heard no heartbeat and started an election for term 4") |
| `sim/chaos.py` | A seed's random fault schedule, for the randomized tests |
| `scenarios.py` | The guided scenarios, as steps that wait for conditions and choose their targets at run time |
| `api.py` | `Session`, shared by the browser and the CLI; `handle()` is the browser's one entry point |
| `web/worker.js` | The module worker that loads Pyodide and the wheel, and passes JSON strings to `handle()` |

### Determinism

Everything random (election timeouts, latency, loss) comes from one seeded generator, time is whole microseconds, events with equal times run in the order they were scheduled, and nothing iterates over a set. So a seed plus a list of actions always gives the same run, whatever `PYTHONHASHSEED` is. Every action is recorded with its time and the number of events processed before it, which pins it exactly even when several events share a timestamp. Scenario captions are recorded as actions too, so a scenario run replays from its history alone.

### Talking to the browser

Crossing between JavaScript and Python is the expensive part, so calls are batched. The page keeps Python about a fifth of a second (of real time) ahead of what it shows: each `advance` returns every event since the last call and a snapshot of the cluster, about ten calls a second at any speed. Messages carry their send, arrival and loss times, and the page interpolates their positions. It never decides anything about Raft.

## Testing

```sh
uv run pytest                    # everything (414 tests)
uv run pytest -m "not seeds"     # skip the 1,000-seed run
uv run ruff check . && uv run ruff format --check . && uv run mypy src tests scripts
```

- **Safety after every event.** The invariant checker runs after every event and action in every randomized test, and raises naming the property and what broke it.
- **1,000 seeds.** Each seed gets its own schedule of crashes, restarts, cut links, partitions, loss changes and client writes, on 3, 5 or 7 servers. A failure prints the seed, the action history and a `raftsim run … --check --all` command that replays it. The test also asserts that at least 100 runs hit each hard path (step-downs, log repairs, truncations, lost messages), so passing means something.
- **Property-based.** Hypothesis generates 300 schedules and shrinks any failure to a minimal one.
- **Recovery.** On 150 seeds, after the faults stop, a stable leader is elected within 3 s and a new write commits within 1.5 s.
- **Unit tests** for the node: elections and the voting rule, log repair, the commit rules (including never committing an older-term entry by counting copies, Figure 8), stale and duplicate messages, restarts.
- **Scenarios** reach their outcomes on their own seed and 40 more; scenario runs and visitor runs replay exactly, whether in one go, in small advances or one event at a time; the CLI command reproduces the run.
- **Determinism** across `PYTHONHASHSEED` values, in a subprocess.
- **Browser parity.** `web/smoke.mjs` loads the built wheel in Pyodide under Node and checks that it answers a list of requests byte for byte like CPython:

  ```sh
  uv run python scripts/build_web.py --no-copy
  cd web && npm install && npm run smoke
  ```

To check that the tests catch real bugs, a planted bug that let a server vote twice in one term made the 1,000-seed test fail at seed 2 with a Leader Completeness violation, Hypothesis shrank it to three servers, and the printed command reproduced it.

## Why Python in the browser

Python reads close to the paper's pseudocode, so the Raft core is easy to check against Figure 2. Running the same package everywhere means the browser shows exactly the code the tests check, instead of a TypeScript port that could drift from it; the smoke test checks that Pyodide and CPython agree. The worker keeps Python off the page's main thread, and with batching the page stays at 60 frames a second in a desktop browser with seven servers at 10× speed.

## Tradeoffs

- **First load.** Pyodide is about 6 MB from a CDN on the first visit (cached after); the raftsim wheel is 44 KB.
- **Speed.** Python in WebAssembly is slower than TypeScript would be. At this scale (a few hundred events per simulated second) it doesn't show.
- **Strict Figure 2.** A new leader doesn't append a no-op entry, so entries from earlier terms only commit with the next write. That's faithful to the figure and makes Figure 8 visible (the log-repair scenario shows it), but real systems add the no-op.
- **Simulated network.** One-way latency drawn uniformly from a range and independent loss per message, decided when the message is sent. No reordering beyond what random latency causes, no duplication, no real sockets.

## Limitations

Out of scope, as planned: snapshots and log compaction, cluster membership changes, and PreVote. Without PreVote, a server that was cut off returns with a higher term and forces an election, which disrupts a healthy leader; you can see it happen. There is no check-quorum either, so a leader cut off in a minority keeps believing it leads (in an older term) until it hears from the majority.

## Building for the web and deploying

The page lives in a Next.js site ([cs-projects](https://github.com/jcteeters/cs-projects), route `/projects/raft`), which serves three files from `public/pyodide/raftsim/`:

- `raftsim-<version>-py3-none-any.whl`, the package
- `worker.js`, a copy of `web/worker.js`
- `build.json`, the raftsim commit it was built from and the Pyodide version

To update them, commit here first (so `build.json` names a clean commit), then:

```sh
uv run python scripts/build_web.py --site ../cs-projects
```

and commit `public/pyodide/raftsim/*` in the site. The site's tests fail if `build.json` says the build was dirty. Pushing the site's `main` branch deploys it on Vercel.

Any static host works the same way: serve the three files from one folder, start the worker with `new Worker(".../worker.js", { type: "module" })` (Pyodide 314 doesn't support classic workers), and post `{ type: "call", id, request }` messages whose `request` is a JSON string for `raftsim.api.handle`. Pyodide comes from jsDelivr. No special headers are needed: nothing uses `SharedArrayBuffer`.

## Layout

```
src/raftsim/
  raft/         messages.py, node.py: the Raft state machine (pure)
  sim/          simulator, invariant checker, narration, actions, chaos schedules, config
  scenarios.py  guided scenarios
  api.py        Session and the browser entry point
  cli.py        raftsim run
tests/          node, simulator, invariants, properties, 1,000 seeds, recovery, scenarios
scripts/        build_web.py (wheel → site), smoke_trace.py (CPython side of the smoke test)
web/            worker.js, smoke.mjs and its requests
```

## License

GNU Affero General Public License v3.0 or later. See [LICENSE](LICENSE).
