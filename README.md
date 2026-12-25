# raftsim

A Raft consensus simulator written from scratch in Python: a deterministic Raft core (Figure 2 of the extended Raft paper), a discrete-event simulator with a seeded network, and a CLI. The same package runs in the browser through Pyodide.

```sh
uv sync
uv run raftsim run --seed 7 --until 1500        # print the event trace
uv run pytest                                   # tests, including Raft's five safety properties
```

Work in progress.

## License

GNU Affero General Public License v3.0 or later. See [LICENSE](LICENSE).
