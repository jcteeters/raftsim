"""One Raft server as a deterministic state machine.

`step(state, event)` returns the new state, the effects for the simulator to
carry out (messages to send, timers to reset or stop, replies to the client)
and notes describing what happened, for the event feed. A node does no I/O,
reads no clock and draws no random numbers: the simulator picks the random
election timeout when it carries out `ResetElectionTimer`.

Every rule follows Figure 2 of the extended Raft paper (Ongaro and Ousterhout).
"""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum

from raftsim.raft.messages import (
    AppendEntries,
    AppendEntriesReply,
    Command,
    LogEntry,
    Message,
    NodeId,
    RequestVote,
    RequestVoteReply,
)

# Most entries a leader sends in one AppendEntries.
MAX_ENTRIES_PER_MESSAGE = 16


class Role(StrEnum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass(frozen=True, slots=True)
class NodeState:
    id: NodeId
    # Every other server, in ascending order.
    peers: tuple[NodeId, ...]

    # Persistent state: survives a crash.
    current_term: int = 0
    voted_for: NodeId | None = None
    log: tuple[LogEntry, ...] = ()

    # Volatile state: lost in a crash.
    role: Role = Role.FOLLOWER
    commit_index: int = 0
    last_applied: int = 0
    leader_id: NodeId | None = None
    kv: Mapping[str, str] = field(default_factory=dict)
    # Candidates: who has granted a vote this term, in ascending order (self included).
    votes: tuple[NodeId, ...] = ()
    # Leaders only.
    next_index: Mapping[NodeId, int] = field(default_factory=dict)
    match_index: Mapping[NodeId, int] = field(default_factory=dict)

    @property
    def cluster_size(self) -> int:
        return len(self.peers) + 1

    @property
    def majority(self) -> int:
        return self.cluster_size // 2 + 1

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def term_at(self, index: int) -> int:
        """Term of the entry at `index` (1-based); 0 for index 0."""
        return self.log[index - 1].term if index > 0 else 0


def new_node(node_id: NodeId, cluster: tuple[NodeId, ...]) -> NodeState:
    return NodeState(id=node_id, peers=tuple(sorted(n for n in cluster if n != node_id)))


def restarted(state: NodeState) -> NodeState:
    """The node after a crash and restart: only current_term, voted_for and log survive."""
    return NodeState(
        id=state.id,
        peers=state.peers,
        current_term=state.current_term,
        voted_for=state.voted_for,
        log=state.log,
    )


# ---------------------------------------------------------------------------
# Events in, effects and notes out
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Receive:
    src: NodeId
    message: Message


@dataclass(frozen=True, slots=True)
class ElectionTimeout:
    pass


@dataclass(frozen=True, slots=True)
class HeartbeatTimeout:
    pass


@dataclass(frozen=True, slots=True)
class ClientRequest:
    request_id: int
    command: Command


type Event = Receive | ElectionTimeout | HeartbeatTimeout | ClientRequest


@dataclass(frozen=True, slots=True)
class Send:
    dst: NodeId
    message: Message


@dataclass(frozen=True, slots=True)
class ResetElectionTimer:
    """Start (or restart) the election timer with a fresh random timeout."""


@dataclass(frozen=True, slots=True)
class StopElectionTimer:
    pass


@dataclass(frozen=True, slots=True)
class ResetHeartbeatTimer:
    pass


@dataclass(frozen=True, slots=True)
class StopHeartbeatTimer:
    pass


@dataclass(frozen=True, slots=True)
class ClientReply:
    request_id: int
    command: Command
    accepted: bool
    # Where the entry went, if accepted.
    index: int | None = None
    term: int | None = None
    # The leader this node knows about, if it rejected the command.
    leader_hint: NodeId | None = None


type Effect = (
    Send
    | ResetElectionTimer
    | StopElectionTimer
    | ResetHeartbeatTimer
    | StopHeartbeatTimer
    | ClientReply
)


class VoteRejection(StrEnum):
    STALE_TERM = "stale-term"
    ALREADY_VOTED = "already-voted"
    LOG_BEHIND = "log-behind"


class AppendRejection(StrEnum):
    STALE_TERM = "stale-term"
    LOG_MISMATCH = "log-mismatch"


@dataclass(frozen=True, slots=True)
class StartedElection:
    term: int
    # True if it was already a candidate (the last election had no winner).
    retry: bool


@dataclass(frozen=True, slots=True)
class BecameLeader:
    term: int
    votes: int


@dataclass(frozen=True, slots=True)
class SawHigherTerm:
    src: NodeId
    term: int
    previous_role: Role


@dataclass(frozen=True, slots=True)
class GaveUpElection:
    leader: NodeId
    term: int


@dataclass(frozen=True, slots=True)
class VoteGranted:
    candidate: NodeId
    term: int


@dataclass(frozen=True, slots=True)
class VoteRefused:
    candidate: NodeId
    term: int
    reason: VoteRejection
    voted_for: NodeId | None


@dataclass(frozen=True, slots=True)
class AppendRefused:
    leader: NodeId
    term: int
    prev_log_index: int
    reason: AppendRejection


@dataclass(frozen=True, slots=True)
class LogTruncated:
    leader: NodeId
    from_index: int
    removed: int


@dataclass(frozen=True, slots=True)
class EntriesAppended:
    leader: NodeId
    first_index: int
    count: int


@dataclass(frozen=True, slots=True)
class NextIndexBackedOff:
    peer: NodeId
    next_index: int


@dataclass(frozen=True, slots=True)
class CommitAdvanced:
    commit_index: int
    # True on the leader, which decided it; false on a follower, which learned it.
    by_leader: bool


@dataclass(frozen=True, slots=True)
class Applied:
    index: int
    command: Command


type Note = (
    StartedElection
    | BecameLeader
    | SawHigherTerm
    | GaveUpElection
    | VoteGranted
    | VoteRefused
    | AppendRefused
    | LogTruncated
    | EntriesAppended
    | NextIndexBackedOff
    | CommitAdvanced
    | Applied
)


@dataclass(frozen=True, slots=True)
class Step:
    state: NodeState
    effects: tuple[Effect, ...]
    notes: tuple[Note, ...]


# ---------------------------------------------------------------------------
# The state machine
# ---------------------------------------------------------------------------


class _Ctx:
    """Collects the new state, effects and notes while one event is handled."""

    def __init__(self, state: NodeState) -> None:
        self.s = state
        self.effects: list[Effect] = []
        self.notes: list[Note] = []

    def send(self, dst: NodeId, message: Message) -> None:
        self.effects.append(Send(dst, message))


def step(state: NodeState, event: Event) -> Step:
    ctx = _Ctx(state)
    match event:
        case Receive(src=src, message=message):
            _receive(ctx, src, message)
        case ElectionTimeout():
            _election_timeout(ctx)
        case HeartbeatTimeout():
            _heartbeat_timeout(ctx)
        case ClientRequest():
            _client_request(ctx, event)
    _apply_committed(ctx)
    return Step(ctx.s, tuple(ctx.effects), tuple(ctx.notes))


def _receive(ctx: _Ctx, src: NodeId, message: Message) -> None:
    # All servers: a higher term in any request or reply means this node is out of date.
    if message.term > ctx.s.current_term:
        previous = ctx.s.role
        ctx.s = replace(
            ctx.s,
            current_term=message.term,
            voted_for=None,
            role=Role.FOLLOWER,
            leader_id=None,
            votes=(),
            next_index={},
            match_index={},
        )
        ctx.notes.append(SawHigherTerm(src, message.term, previous))
        if previous is Role.LEADER:
            ctx.effects += [StopHeartbeatTimer(), ResetElectionTimer()]
    match message:
        case RequestVote():
            _on_request_vote(ctx, message)
        case RequestVoteReply():
            _on_vote_reply(ctx, src, message)
        case AppendEntries():
            _on_append_entries(ctx, message)
        case AppendEntriesReply():
            _on_append_reply(ctx, src, message)


def _election_timeout(ctx: _Ctx) -> None:
    s = ctx.s
    if s.role is Role.LEADER:
        return
    term = s.current_term + 1
    ctx.s = replace(
        s, current_term=term, role=Role.CANDIDATE, voted_for=s.id, votes=(s.id,), leader_id=None
    )
    ctx.notes.append(StartedElection(term, retry=s.role is Role.CANDIDATE))
    ctx.effects.append(ResetElectionTimer())
    request = RequestVote(term, s.id, s.last_log_index, s.last_log_term)
    for peer in s.peers:
        ctx.send(peer, request)
    _maybe_win(ctx)


def _on_request_vote(ctx: _Ctx, rv: RequestVote) -> None:
    s = ctx.s
    if rv.term < s.current_term:
        reason = VoteRejection.STALE_TERM
    elif s.voted_for is not None and s.voted_for != rv.candidate_id:
        reason = VoteRejection.ALREADY_VOTED
    elif (rv.last_log_term, rv.last_log_index) < (s.last_log_term, s.last_log_index):
        # Election restriction: the candidate's log must be at least as up to date.
        reason = VoteRejection.LOG_BEHIND
    else:
        ctx.s = replace(s, voted_for=rv.candidate_id)
        ctx.effects.append(ResetElectionTimer())
        ctx.notes.append(VoteGranted(rv.candidate_id, s.current_term))
        ctx.send(rv.candidate_id, RequestVoteReply(s.current_term, vote_granted=True))
        return
    ctx.notes.append(VoteRefused(rv.candidate_id, rv.term, reason, s.voted_for))
    ctx.send(rv.candidate_id, RequestVoteReply(s.current_term, vote_granted=False))


def _on_vote_reply(ctx: _Ctx, src: NodeId, reply: RequestVoteReply) -> None:
    s = ctx.s
    # Stale replies (an older election, or after this node won or stepped down) are ignored.
    if s.role is not Role.CANDIDATE or reply.term != s.current_term:
        return
    if reply.vote_granted and src not in s.votes:
        ctx.s = replace(s, votes=tuple(sorted((*s.votes, src))))
        _maybe_win(ctx)


def _maybe_win(ctx: _Ctx) -> None:
    s = ctx.s
    if s.role is not Role.CANDIDATE or len(s.votes) < s.majority:
        return
    ctx.s = replace(
        s,
        role=Role.LEADER,
        leader_id=s.id,
        votes=(),
        next_index={p: s.last_log_index + 1 for p in s.peers},
        match_index={p: 0 for p in s.peers},
    )
    ctx.notes.append(BecameLeader(s.current_term, len(s.votes)))
    ctx.effects += [StopElectionTimer(), ResetHeartbeatTimer()]
    for peer in s.peers:
        _send_append(ctx, peer)


def _send_append(ctx: _Ctx, peer: NodeId) -> None:
    s = ctx.s
    next_index = s.next_index[peer]
    prev = next_index - 1
    entries = s.log[prev : prev + MAX_ENTRIES_PER_MESSAGE]
    ctx.send(
        peer, AppendEntries(s.current_term, s.id, prev, s.term_at(prev), entries, s.commit_index)
    )


def _heartbeat_timeout(ctx: _Ctx) -> None:
    if ctx.s.role is not Role.LEADER:
        return
    for peer in ctx.s.peers:
        _send_append(ctx, peer)
    ctx.effects.append(ResetHeartbeatTimer())


def _on_append_entries(ctx: _Ctx, ae: AppendEntries) -> None:
    s = ctx.s
    if ae.term < s.current_term:
        ctx.notes.append(
            AppendRefused(ae.leader_id, ae.term, ae.prev_log_index, AppendRejection.STALE_TERM)
        )
        ctx.send(ae.leader_id, AppendEntriesReply(s.current_term, False, ae.prev_log_index))
        return
    if s.role is Role.LEADER:
        # Two leaders in one term would break Election Safety; the vote rules prevent it.
        raise RuntimeError(
            f"S{s.id} is leader of term {s.current_term} and heard from leader S{ae.leader_id}"
        )
    if s.role is Role.CANDIDATE:
        ctx.notes.append(GaveUpElection(ae.leader_id, ae.term))
    s = replace(s, role=Role.FOLLOWER, leader_id=ae.leader_id, votes=())
    ctx.s = s
    ctx.effects.append(ResetElectionTimer())

    # Consistency check: the log must hold an entry at prev_log_index with prev_log_term.
    if ae.prev_log_index > s.last_log_index or s.term_at(ae.prev_log_index) != ae.prev_log_term:
        ctx.notes.append(
            AppendRefused(ae.leader_id, ae.term, ae.prev_log_index, AppendRejection.LOG_MISMATCH)
        )
        ctx.send(ae.leader_id, AppendEntriesReply(s.current_term, False, ae.prev_log_index))
        return

    # Delete an entry that conflicts with a new one, and everything after it, then
    # append what is missing. Entries already present are kept, so a stale or
    # duplicate message never deletes entries that a newer one added.
    log = list(s.log)
    appended_from = 0
    for offset, entry in enumerate(ae.entries):
        index = ae.prev_log_index + 1 + offset
        if index <= len(log):
            if log[index - 1].term == entry.term:
                continue
            ctx.notes.append(LogTruncated(ae.leader_id, index, len(log) - index + 1))
            del log[index - 1 :]
        log.append(entry)
        appended_from = appended_from or index
    if appended_from:
        ctx.notes.append(EntriesAppended(ae.leader_id, appended_from, len(log) - appended_from + 1))
        s = replace(s, log=tuple(log))

    last_new = ae.prev_log_index + len(ae.entries)
    commit = max(s.commit_index, min(ae.leader_commit, last_new))
    if commit > s.commit_index:
        s = replace(s, commit_index=commit)
        ctx.notes.append(CommitAdvanced(commit, by_leader=False))
    ctx.s = s
    ctx.send(ae.leader_id, AppendEntriesReply(s.current_term, True, last_new))


def _on_append_reply(ctx: _Ctx, src: NodeId, reply: AppendEntriesReply) -> None:
    s = ctx.s
    if s.role is not Role.LEADER or reply.term != s.current_term:
        return
    if reply.success:
        match_index = max(s.match_index[src], reply.index)
        next_index = max(s.next_index[src], reply.index + 1)
        ctx.s = replace(
            s,
            match_index={**s.match_index, src: match_index},
            next_index={**s.next_index, src: next_index},
        )
        _advance_commit(ctx)
        if next_index <= ctx.s.last_log_index:
            _send_append(ctx, src)
    elif reply.index == s.next_index[src] - 1 and reply.index > 0:
        # Only a reply to the latest probe moves next_index back; duplicates and
        # replies to older probes are ignored.
        next_index = s.next_index[src] - 1
        ctx.s = replace(s, next_index={**s.next_index, src: next_index})
        ctx.notes.append(NextIndexBackedOff(src, next_index))
        _send_append(ctx, src)


def _advance_commit(ctx: _Ctx) -> None:
    """Commit the highest index stored on a majority, but only if it is from the current term."""
    s = ctx.s
    for n in range(s.last_log_index, s.commit_index, -1):
        if s.term_at(n) != s.current_term:
            # Terms never decrease along a log, so no lower index is from this term either.
            break
        stored = 1 + sum(1 for p in s.peers if s.match_index[p] >= n)
        if stored >= s.majority:
            ctx.s = replace(s, commit_index=n)
            ctx.notes.append(CommitAdvanced(n, by_leader=True))
            return


def _client_request(ctx: _Ctx, request: ClientRequest) -> None:
    s = ctx.s
    if s.role is not Role.LEADER:
        ctx.effects.append(
            ClientReply(
                request.request_id, request.command, accepted=False, leader_hint=s.leader_id
            )
        )
        return
    entry = LogEntry(s.current_term, request.command)
    ctx.s = replace(s, log=(*s.log, entry))
    index = ctx.s.last_log_index
    ctx.effects.append(
        ClientReply(
            request.request_id, request.command, accepted=True, index=index, term=s.current_term
        )
    )
    for peer in s.peers:
        if ctx.s.next_index[peer] == index:
            _send_append(ctx, peer)
    _advance_commit(ctx)


def _apply_committed(ctx: _Ctx) -> None:
    s = ctx.s
    if s.last_applied >= s.commit_index:
        return
    kv = dict(s.kv)
    for index in range(s.last_applied + 1, s.commit_index + 1):
        command = s.log[index - 1].command
        kv[command.key] = command.value
        ctx.notes.append(Applied(index, command))
    ctx.s = replace(s, kv=kv, last_applied=s.commit_index)
