"""Unit tests for one node: voting, log repair and the commit rules."""

from dataclasses import replace
from typing import Any

from raftsim.raft.messages import (
    AppendEntries,
    AppendEntriesReply,
    Command,
    LogEntry,
    RequestVote,
    RequestVoteReply,
)
from raftsim.raft.node import (
    ClientReply,
    ClientRequest,
    ElectionTimeout,
    NodeState,
    Receive,
    ResetElectionTimer,
    ResetHeartbeatTimer,
    Role,
    Send,
    Step,
    StopElectionTimer,
    StopHeartbeatTimer,
    new_node,
    restarted,
    step,
)

CLUSTER = (1, 2, 3, 4, 5)


def node(node_id: int = 1, **changes: Any) -> NodeState:
    return replace(new_node(node_id, CLUSTER), **changes)


def entry(term: int, value: str = "v") -> LogEntry:
    return LogEntry(term, Command("x", value))


def sent(result: Step) -> list[Send]:
    return [e for e in result.effects if isinstance(e, Send)]


def only_reply(result: Step) -> object:
    messages = sent(result)
    assert len(messages) == 1
    return messages[0].message


def leader(**changes: Any) -> NodeState:
    """S1 as leader of term 3, with every follower caught up to its log."""
    base = node(1, current_term=3, role=Role.LEADER, leader_id=1, voted_for=1)
    s = replace(base, **changes)
    peers = s.peers
    return replace(
        s,
        next_index=dict.fromkeys(peers, len(s.log) + 1),
        match_index=dict.fromkeys(peers, 0),
    )


# -- voting --------------------------------------------------------------------


def test_grants_vote_to_up_to_date_candidate_and_resets_timer() -> None:
    result = step(node(2, current_term=1), Receive(3, RequestVote(1, 3, 0, 0)))
    assert result.state.voted_for == 3
    assert only_reply(result) == RequestVoteReply(1, vote_granted=True)
    assert ResetElectionTimer() in result.effects


def test_refuses_vote_for_stale_term() -> None:
    result = step(node(2, current_term=5), Receive(3, RequestVote(4, 3, 9, 4)))
    assert result.state.voted_for is None
    assert only_reply(result) == RequestVoteReply(5, vote_granted=False)


def test_votes_once_per_term_but_repeats_a_vote_for_the_same_candidate() -> None:
    voted = step(node(2, current_term=1), Receive(3, RequestVote(1, 3, 0, 0))).state
    other = step(voted, Receive(4, RequestVote(1, 4, 0, 0)))
    assert only_reply(other) == RequestVoteReply(1, vote_granted=False)
    again = step(voted, Receive(3, RequestVote(1, 3, 0, 0)))
    assert only_reply(again) == RequestVoteReply(1, vote_granted=True)


def test_election_restriction_compares_last_term_then_length() -> None:
    voter = node(2, current_term=4, log=(entry(1), entry(3), entry(3)))
    behind_term = step(voter, Receive(3, RequestVote(4, 3, 5, 2)))
    assert only_reply(behind_term) == RequestVoteReply(4, vote_granted=False)
    shorter = step(voter, Receive(3, RequestVote(4, 3, 2, 3)))
    assert only_reply(shorter) == RequestVoteReply(4, vote_granted=False)
    newer_term_but_shorter = step(voter, Receive(3, RequestVote(4, 3, 1, 4)))
    assert only_reply(newer_term_but_shorter) == RequestVoteReply(4, vote_granted=True)
    same = step(voter, Receive(3, RequestVote(4, 3, 3, 3)))
    assert only_reply(same) == RequestVoteReply(4, vote_granted=True)


def test_higher_term_request_clears_the_old_vote() -> None:
    voted = node(2, current_term=1, voted_for=4)
    result = step(voted, Receive(3, RequestVote(2, 3, 0, 0)))
    assert result.state.current_term == 2
    assert result.state.voted_for == 3


def test_election_timeout_starts_an_election() -> None:
    result = step(node(1, current_term=2, log=(entry(2),)), ElectionTimeout())
    s = result.state
    assert (s.role, s.current_term, s.voted_for, s.votes) == (Role.CANDIDATE, 3, 1, (1,))
    assert [m.dst for m in sent(result)] == [2, 3, 4, 5]
    assert {m.message for m in sent(result)} == {RequestVote(3, 1, 1, 2)}
    assert ResetElectionTimer() in result.effects


def test_candidate_needs_a_majority_and_counts_each_voter_once() -> None:
    candidate = step(node(1), ElectionTimeout()).state
    once = step(candidate, Receive(2, RequestVoteReply(1, True))).state
    twice = step(once, Receive(2, RequestVoteReply(1, True))).state
    assert twice.role is Role.CANDIDATE and twice.votes == (1, 2)
    refused = step(twice, Receive(4, RequestVoteReply(1, False))).state
    assert refused.role is Role.CANDIDATE
    won = step(refused, Receive(3, RequestVoteReply(1, True)))
    assert won.state.role is Role.LEADER
    assert StopElectionTimer() in won.effects and ResetHeartbeatTimer() in won.effects
    # A new leader announces itself to every peer straight away.
    assert sorted(m.dst for m in sent(won)) == [2, 3, 4, 5]


def test_candidate_ignores_votes_from_an_older_election() -> None:
    candidate = step(node(1, current_term=4), ElectionTimeout()).state  # term 5
    result = step(candidate, Receive(2, RequestVoteReply(4, True)))
    assert result.state.votes == (1,)


def test_any_higher_term_turns_a_leader_into_a_follower() -> None:
    s = leader()
    result = step(s, Receive(4, AppendEntriesReply(7, False, 0)))
    assert (result.state.role, result.state.current_term, result.state.voted_for) == (
        Role.FOLLOWER,
        7,
        None,
    )
    assert StopHeartbeatTimer() in result.effects and ResetElectionTimer() in result.effects


def test_candidate_gives_up_when_a_leader_of_its_term_appears() -> None:
    candidate = step(node(2, current_term=2), ElectionTimeout()).state  # term 3
    result = step(candidate, Receive(4, AppendEntries(3, 4, 0, 0, (), 0)))
    assert result.state.role is Role.FOLLOWER and result.state.leader_id == 4


# -- log replication and repair -------------------------------------------------


def test_rejects_entries_when_the_previous_entry_is_missing_or_different() -> None:
    follower = node(2, current_term=3, log=(entry(1), entry(2)))
    missing = step(follower, Receive(1, AppendEntries(3, 1, 5, 3, (entry(3),), 0)))
    assert only_reply(missing) == AppendEntriesReply(3, False, 5)
    different = step(follower, Receive(1, AppendEntries(3, 1, 2, 1, (entry(3),), 0)))
    assert only_reply(different) == AppendEntriesReply(3, False, 2)
    assert different.state.log == follower.log


def test_deletes_a_conflicting_suffix_and_appends_the_leaders_entries() -> None:
    follower = node(2, current_term=3, log=(entry(1), entry(2, "a"), entry(2, "b")))
    result = step(follower, Receive(1, AppendEntries(3, 1, 1, 1, (entry(3, "c"),), 0)))
    assert result.state.log == (entry(1), entry(3, "c"))
    assert only_reply(result) == AppendEntriesReply(3, True, 2)


def test_a_stale_or_duplicate_append_never_deletes_newer_entries() -> None:
    follower = node(2, current_term=3, log=(entry(3, "a"), entry(3, "b"), entry(3, "c")))
    old = step(follower, Receive(1, AppendEntries(3, 1, 0, 0, (entry(3, "a"),), 0)))
    assert old.state.log == follower.log
    assert only_reply(old) == AppendEntriesReply(3, True, 1)


def test_rejects_appends_from_an_older_term() -> None:
    follower = node(2, current_term=5)
    result = step(follower, Receive(1, AppendEntries(4, 1, 0, 0, (entry(4),), 0)))
    assert result.state.log == ()
    assert only_reply(result) == AppendEntriesReply(5, False, 0)


def test_follower_commit_is_capped_at_the_last_new_entry_and_never_decreases() -> None:
    follower = node(2, current_term=3, log=(entry(3), entry(3), entry(3)), commit_index=1)
    result = step(follower, Receive(1, AppendEntries(3, 1, 0, 0, (entry(3),), 3)))
    assert result.state.commit_index == 1  # min(3, last new entry 1) is not above 1
    result = step(follower, Receive(1, AppendEntries(3, 1, 1, 3, (entry(3),), 3)))
    assert result.state.commit_index == 2
    stale = step(result.state, Receive(1, AppendEntries(3, 1, 0, 0, (), 3)))
    assert stale.state.commit_index == 2


def test_followers_apply_committed_entries_in_order() -> None:
    follower = node(
        2, current_term=3, log=(LogEntry(3, Command("x", "1")), LogEntry(3, Command("x", "2")))
    )
    result = step(follower, Receive(1, AppendEntries(3, 1, 2, 3, (), 2)))
    assert result.state.last_applied == 2
    assert dict(result.state.kv) == {"x": "2"}


def test_leader_backs_off_once_per_failed_probe() -> None:
    s = leader(log=(entry(1), entry(2), entry(3)))  # next_index 4 for everyone
    failed = step(s, Receive(2, AppendEntriesReply(3, False, 3)))
    assert failed.state.next_index[2] == 3
    assert sent(failed)[0].message == AppendEntries(3, 1, 2, 2, (entry(3),), 0)
    duplicate = step(failed.state, Receive(2, AppendEntriesReply(3, False, 3)))
    assert duplicate.state.next_index[2] == 3
    assert sent(duplicate) == []


def test_leader_ignores_stale_success_replies() -> None:
    s = leader(log=(entry(3), entry(3)))
    caught_up = step(s, Receive(2, AppendEntriesReply(3, True, 2))).state
    stale = step(caught_up, Receive(2, AppendEntriesReply(3, True, 1))).state
    assert (stale.match_index[2], stale.next_index[2]) == (2, 3)


# -- commit rules ----------------------------------------------------------------


def test_leader_commits_once_a_majority_stores_a_current_term_entry() -> None:
    s = leader(log=(entry(3),))
    one = step(s, Receive(2, AppendEntriesReply(3, True, 1))).state
    assert one.commit_index == 0  # 2 of 5
    two = step(one, Receive(3, AppendEntriesReply(3, True, 1))).state
    assert two.commit_index == 1  # 3 of 5
    assert two.last_applied == 1


def test_leader_never_commits_an_older_term_entry_by_counting_replicas() -> None:
    # Figure 8 of the paper: an entry from term 2 on a majority is not safe to
    # commit by a term 4 leader until an entry from term 4 is committed after it.
    s = leader(current_term=4, log=(entry(2),))
    for peer in (2, 3, 4, 5):
        s = step(s, Receive(peer, AppendEntriesReply(4, True, 1))).state
    assert s.commit_index == 0
    s = step(s, ClientRequest(1, Command("y", "1"))).state
    for peer in (2, 3):
        s = step(s, Receive(peer, AppendEntriesReply(4, True, 2))).state
    assert s.commit_index == 2


def test_followers_reject_client_commands_and_point_to_the_leader() -> None:
    follower = node(2, current_term=3, leader_id=4)
    result = step(follower, ClientRequest(7, Command("x", "5")))
    assert result.effects == (ClientReply(7, Command("x", "5"), accepted=False, leader_hint=4),)
    candidate = step(node(2), ElectionTimeout()).state
    result = step(candidate, ClientRequest(8, Command("x", "5")))
    assert result.effects == (ClientReply(8, Command("x", "5"), accepted=False, leader_hint=None),)


def test_leader_accepts_a_command_and_replicates_it() -> None:
    result = step(leader(), ClientRequest(1, Command("x", "5")))
    assert result.state.log == (LogEntry(3, Command("x", "5")),)
    assert ClientReply(1, Command("x", "5"), accepted=True, index=1, term=3) in result.effects
    assert sorted(m.dst for m in sent(result)) == [2, 3, 4, 5]


def test_a_restart_keeps_term_vote_and_log_and_loses_everything_else() -> None:
    s = leader(log=(entry(3),), commit_index=1, last_applied=1, kv={"x": "v"})
    back = restarted(s)
    assert (back.current_term, back.voted_for, back.log) == (3, 1, s.log)
    assert (back.role, back.commit_index, back.last_applied, dict(back.kv)) == (
        Role.FOLLOWER,
        0,
        0,
        {},
    )
    assert back.leader_id is None and dict(back.next_index) == {}
