"""Plain-English text for the trace, shared by the CLI and the browser's event feed."""

from raftsim.raft.messages import (
    AppendEntries,
    AppendEntriesReply,
    Message,
    NodeId,
    RequestVote,
    RequestVoteReply,
)
from raftsim.raft.node import (
    AppendRefused,
    AppendRejection,
    Applied,
    BecameLeader,
    ClientReply,
    CommitAdvanced,
    EntriesAppended,
    GaveUpElection,
    LogTruncated,
    NextIndexBackedOff,
    Note,
    Role,
    SawHigherTerm,
    StartedElection,
    VoteGranted,
    VoteRefused,
    VoteRejection,
)


def name(node: NodeId) -> str:
    return f"S{node}"


def entries(n: int, adjective: str = "") -> str:
    """ "1 entry", "3 conflicting entries"."""
    words = f"{adjective} entry" if n == 1 else f"{adjective} entries"
    return f"{n} {words.strip()}"


def message_label(message: Message) -> str:
    """A short description of a message, e.g. "AppendEntries (term 3, 2 entries)"."""
    match message:
        case RequestVote(term=t, last_log_index=i, last_log_term=lt):
            return f"RequestVote (term {t}, last log {i}@{lt})"
        case RequestVoteReply(term=t, vote_granted=g):
            return f"vote {'granted' if g else 'refused'} (term {t})"
        case AppendEntries(term=t, entries=batch, prev_log_index=p, leader_commit=c):
            if not batch:
                return f"heartbeat (term {t}, commit {c})"
            return f"AppendEntries (term {t}, {entries(len(batch))} after {p})"
        case AppendEntriesReply(term=t, success=ok, index=i):
            return f"append {'ok up to ' + str(i) if ok else 'rejected at ' + str(i)} (term {t})"


def note_text(node: NodeId, note: Note, cluster_size: int) -> tuple[str, str, tuple[NodeId, ...]]:
    """(kind, text, nodes involved) for one note from a node."""
    me = name(node)
    match note:
        case StartedElection(term=t, retry=retry):
            if retry:
                text = f"{me}'s election ended with no winner, so it started another for term {t}"
            else:
                text = f"{me} heard no heartbeat and started an election for term {t}"
            return "election", text, (node,)
        case BecameLeader(term=t, votes=v):
            return (
                "leader",
                f"{me} won term {t} with {v} of {cluster_size} votes and became leader",
                (node,),
            )
        case SawHigherTerm(src=src, term=t, previous_role=role):
            if role is Role.FOLLOWER:
                return "term", f"{me} moved to term {t} after hearing from {name(src)}", (node, src)
            return (
                "step-down",
                f"{me} saw term {t} from {name(src)} and stepped down from {role} to follower",
                (node, src),
            )
        case GaveUpElection(leader=leader, term=t):
            return (
                "step-down",
                f"{me} heard from {name(leader)}, leader of term {t}, and gave up its own election",
                (node, leader),
            )
        case VoteGranted(candidate=c, term=t):
            return "vote", f"{me} voted for {name(c)} in term {t}", (node, c)
        case VoteRefused(candidate=c, term=t, reason=reason, voted_for=voted):
            because = {
                VoteRejection.STALE_TERM: f"term {t} is out of date",
                VoteRejection.ALREADY_VOTED: f"it already voted for {name(voted or 0)} this term",
                VoteRejection.LOG_BEHIND: f"{name(c)}'s log is behind its own",
            }[reason]
            return "vote", f"{me} refused to vote for {name(c)}: {because}", (node, c)
        case AppendRefused(leader=leader, term=t, prev_log_index=p, reason=reason):
            if reason is AppendRejection.STALE_TERM:
                text = f"{me} ignored {name(leader)}'s entries: term {t} is out of date"
            else:
                text = (
                    f"{me}'s log doesn't match {name(leader)}'s at index {p}, "
                    "so it asked for earlier entries"
                )
            return "append", text, (node, leader)
        case LogTruncated(leader=leader, from_index=i, removed=n):
            return (
                "repair",
                f"{me} deleted {entries(n, 'conflicting')} from index {i} on, "
                f"to match {name(leader)}",
                (node, leader),
            )
        case EntriesAppended(leader=leader, first_index=i, count=n):
            span = f"index {i}" if n == 1 else f"indexes {i}-{i + n - 1}"
            return "append", f"{me} copied {span} from {name(leader)}", (node, leader)
        case NextIndexBackedOff(peer=p, next_index=i):
            return "repair", f"{me} will retry {name(p)} from index {i}", (node, p)
        case CommitAdvanced(commit_index=i, by_leader=by_leader):
            if by_leader:
                return "commit", f"{me} committed up to index {i}: a majority has it", (node,)
            return "commit", f"{me} learned that index {i} is committed", (node,)
        case Applied(index=i, command=c):
            return "apply", f"{me} applied {c} (index {i})", (node,)


def client_reply_text(node: NodeId, reply: ClientReply) -> str:
    me = name(node)
    if reply.accepted:
        return f"{me} accepted {reply.command} as index {reply.index} in term {reply.term}"
    if reply.leader_hint is not None:
        return f"{me} rejected {reply.command}: it isn't the leader; try {name(reply.leader_hint)}"
    return f"{me} rejected {reply.command}: it isn't the leader and doesn't know who is"
