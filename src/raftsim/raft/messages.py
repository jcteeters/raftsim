"""Raft's log entries and the four RPC messages (Figure 2 of the extended Raft paper)."""

from dataclasses import dataclass
from enum import StrEnum

type NodeId = int


@dataclass(frozen=True, slots=True)
class Command:
    """A client command for the key-value store: SET key value."""

    key: str
    value: str

    def __str__(self) -> str:
        return f"SET {self.key} {self.value}"


@dataclass(frozen=True, slots=True)
class LogEntry:
    term: int
    command: Command


@dataclass(frozen=True, slots=True)
class RequestVote:
    term: int
    candidate_id: NodeId
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True, slots=True)
class RequestVoteReply:
    term: int
    vote_granted: bool


@dataclass(frozen=True, slots=True)
class AppendEntries:
    term: int
    leader_id: NodeId
    prev_log_index: int
    prev_log_term: int
    entries: tuple[LogEntry, ...]
    leader_commit: int


@dataclass(frozen=True, slots=True)
class AppendEntriesReply:
    term: int
    success: bool
    # Which request this answers. On success, the index of the last entry now known
    # to match the leader's log (prev_log_index + len(entries)); on failure, the
    # request's prev_log_index. Figure 2's reply has only term and success; this
    # lets the leader ignore stale, duplicate and out-of-order replies safely.
    index: int


type Message = RequestVote | RequestVoteReply | AppendEntries | AppendEntriesReply


class MessageKind(StrEnum):
    """How a message is drawn: AppendEntries with no entries is a heartbeat."""

    VOTE_REQUEST = "vote-request"
    VOTE_REPLY = "vote-reply"
    HEARTBEAT = "heartbeat"
    APPEND = "append"
    APPEND_REPLY = "append-reply"


def kind_of(message: Message) -> MessageKind:
    match message:
        case RequestVote():
            return MessageKind.VOTE_REQUEST
        case RequestVoteReply():
            return MessageKind.VOTE_REPLY
        case AppendEntries(entries=entries):
            return MessageKind.APPEND if entries else MessageKind.HEARTBEAT
        case AppendEntriesReply():
            return MessageKind.APPEND_REPLY
