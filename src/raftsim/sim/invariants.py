"""Raft's five safety properties (Figure 3 of the extended paper), checked after every event.

Attach an `InvariantChecker` to a simulator with `checker.attach(sim)`; it raises
`InvariantViolation` the moment any property fails.

Two nodes may both believe they are leader at once, during a partition, as long
as their terms differ. That is allowed: Election Safety is about one leader
per term.
"""

from raftsim.raft.messages import Command, LogEntry, NodeId
from raftsim.raft.node import Role
from raftsim.sim.simulator import Simulator


class InvariantViolation(AssertionError):
    def __init__(self, prop: str, detail: str) -> None:
        super().__init__(f"{prop}: {detail}")
        self.prop = prop
        self.detail = detail


ELECTION_SAFETY = "Election Safety"
LEADER_APPEND_ONLY = "Leader Append-Only"
LOG_MATCHING = "Log Matching"
LEADER_COMPLETENESS = "Leader Completeness"
STATE_MACHINE_SAFETY = "State Machine Safety"


class InvariantChecker:
    def __init__(self) -> None:
        # Election Safety: who led each term.
        self.leader_of_term: dict[int, NodeId] = {}
        # Leader Append-Only: each leader's log the last time it was checked, by (node, term).
        self.leader_log: dict[tuple[NodeId, int], tuple[LogEntry, ...]] = {}
        # Leader Completeness: every committed entry, and the term in which it was committed.
        self.committed: dict[int, tuple[LogEntry, int]] = {}
        # State Machine Safety: the command applied at each index.
        self.applied: dict[int, Command] = {}
        self._seen_commit: dict[NodeId, int] = {}
        self._seen_applied: dict[NodeId, int] = {}
        self._seen_log: dict[NodeId, tuple[LogEntry, ...]] = {}
        self.checks = 0

    def attach(self, sim: Simulator) -> InvariantChecker:
        sim.observers.append(self.check)
        self.check(sim)
        return self

    def check(self, sim: Simulator) -> None:
        self.checks += 1
        ids = sim.ids
        for i in ids:
            s = sim.nodes[i]
            # A restarted node starts again from commit 0 and applied 0.
            seen_commit = min(self._seen_commit.get(i, 0), s.commit_index)
            for index in range(seen_commit + 1, s.commit_index + 1):
                entry = s.log[index - 1]
                known = self.committed.get(index)
                if known is None:
                    self.committed[index] = (entry, s.current_term)
                elif known[0] != entry:
                    raise InvariantViolation(
                        STATE_MACHINE_SAFETY,
                        f"S{i} committed {entry} at index {index}, "
                        f"but {known[0]} was committed there",
                    )
            self._seen_commit[i] = s.commit_index

            seen_applied = min(self._seen_applied.get(i, 0), s.last_applied)
            for index in range(seen_applied + 1, s.last_applied + 1):
                command = s.log[index - 1].command
                known_command = self.applied.setdefault(index, command)
                if known_command != command:
                    raise InvariantViolation(
                        STATE_MACHINE_SAFETY,
                        f"S{i} applied {command} at index {index}, "
                        f"but another node applied {known_command}",
                    )
            self._seen_applied[i] = s.last_applied

        for i in ids:
            s = sim.nodes[i]
            if s.role is not Role.LEADER:
                continue
            leader = self.leader_of_term.setdefault(s.current_term, i)
            if leader != i:
                raise InvariantViolation(
                    ELECTION_SAFETY, f"S{leader} and S{i} were both leader in term {s.current_term}"
                )
            key = (i, s.current_term)
            before = self.leader_log.get(key)
            if before is not None and s.log[: len(before)] != before:
                raise InvariantViolation(
                    LEADER_APPEND_ONLY,
                    f"S{i}, leader of term {s.current_term}, changed or removed its own entries",
                )
            self.leader_log[key] = s.log
            for index, (entry, term) in self.committed.items():
                if term < s.current_term and (index > len(s.log) or s.log[index - 1] != entry):
                    raise InvariantViolation(
                        LEADER_COMPLETENESS,
                        f"S{i}, leader of term {s.current_term}, is missing {entry} at index "
                        f"{index}, committed in term {term}",
                    )

        changed = [i for i in ids if self._seen_log.get(i) is not sim.nodes[i].log]
        for i in changed:
            for j in ids:
                if j != i and not (j in changed and j < i):
                    _check_log_matching(i, sim.nodes[i].log, j, sim.nodes[j].log)
        for i in changed:
            self._seen_log[i] = sim.nodes[i].log


def _check_log_matching(
    a: NodeId, log_a: tuple[LogEntry, ...], b: NodeId, log_b: tuple[LogEntry, ...]
) -> None:
    """If two logs have an entry with the same index and term, they match up to there."""
    for index in range(min(len(log_a), len(log_b)), 0, -1):
        if log_a[index - 1].term == log_b[index - 1].term:
            if log_a[:index] != log_b[:index]:
                raise InvariantViolation(
                    LOG_MATCHING,
                    f"S{a} and S{b} both have a term {log_a[index - 1].term} entry at index "
                    f"{index}, but their logs differ before it",
                )
            return
