"""A deterministic discrete-event simulator for a Raft cluster.

Time is a virtual clock in whole microseconds. Pending events sit in a heapq
ordered by (time, sequence number), so equal times keep the order they were
scheduled in. All randomness (latency, loss, election timeouts) comes from one
`random.Random(seed)`, drawn in a fixed order, and every loop over nodes or
messages runs in ascending id order, never over a set. The same seed and the
same actions therefore always give the same run.

When a message is sent, the network decides right away when it arrives, or
where along the link it is lost, so a viewer can animate it without asking
again. Cutting a link loses the messages already on it at that moment.
"""

import heapq
import random
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from raftsim.raft.messages import (
    AppendEntries,
    AppendEntriesReply,
    Command,
    Message,
    MessageKind,
    NodeId,
    RequestVoteReply,
    kind_of,
)
from raftsim.raft.node import (
    ClientReply,
    ClientRequest,
    ElectionTimeout,
    Event,
    HeartbeatTimeout,
    NodeState,
    Receive,
    ResetElectionTimer,
    ResetHeartbeatTimer,
    Role,
    Send,
    StopElectionTimer,
    StopHeartbeatTimer,
    new_node,
    restarted,
    step,
)
from raftsim.sim.actions import (
    Action,
    Caption,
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
from raftsim.sim.config import Config, to_ms, to_us
from raftsim.sim.narrate import client_reply_text, message_label, name, note_text


class TimerKind(StrEnum):
    ELECTION = "election"
    HEARTBEAT = "heartbeat"


class LossReason(StrEnum):
    PACKET_LOSS = "packet-loss"
    LINK_CUT = "link-cut"
    NODE_DOWN = "node-down"


@dataclass(slots=True)
class InFlight:
    id: int
    src: NodeId
    dst: NodeId
    message: Message
    kind: MessageKind
    sent_us: int
    arrive_us: int
    lost_us: int | None = None
    loss_reason: LossReason | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "src": self.src,
            "dst": self.dst,
            "kind": str(self.kind),
            "label": message_label(self.message),
            "term": self.message.term,
            # Entries carried (AppendEntries) and the answer (replies), for drawing.
            "entries": len(self.message.entries) if isinstance(self.message, AppendEntries) else 0,
            "ok": _answer(self.message),
            "sent_ms": to_ms(self.sent_us),
            "arrive_ms": to_ms(self.arrive_us),
            "lost_ms": None if self.lost_us is None else to_ms(self.lost_us),
            "loss_reason": None if self.loss_reason is None else str(self.loss_reason),
        }


def _answer(message: Message) -> bool | None:
    match message:
        case RequestVoteReply(vote_granted=granted):
            return granted
        case AppendEntriesReply(success=success):
            return success
        case _:
            return None


# Trace kinds for one message's life; the event feed leaves out sent and delivered.
MESSAGE_SENT = "message-sent"
MESSAGE_DELIVERED = "message-delivered"
MESSAGE_LOST = "message-lost"


@dataclass(frozen=True, slots=True)
class TraceEvent:
    seq: int
    time_us: int
    kind: str
    text: str
    nodes: tuple[NodeId, ...]
    # The message's details, for message-sent, message-delivered and message-lost.
    message: dict[str, Any] | None = None

    @property
    def detail(self) -> bool:
        return self.kind in (MESSAGE_SENT, MESSAGE_DELIVERED)

    def line(self) -> str:
        return f"{to_ms(self.time_us):10.3f} ms  {self.text}"

    def to_json(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "time_ms": to_ms(self.time_us),
            "kind": self.kind,
            "text": self.text,
            "nodes": list(self.nodes),
            "detail": self.detail,
            "message": self.message,
        }


@dataclass(frozen=True, slots=True)
class _Deliver:
    message_id: int


@dataclass(frozen=True, slots=True)
class _Lose:
    message_id: int


@dataclass(frozen=True, slots=True)
class _Timer:
    node: NodeId
    kind: TimerKind
    generation: int


type _Payload = _Deliver | _Lose | _Timer

type Observer = Callable[["Simulator"], None]


class Simulator:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.rng = random.Random(config.seed)
        self.ids: tuple[NodeId, ...] = tuple(range(1, config.nodes + 1))
        self.nodes: dict[NodeId, NodeState] = {i: new_node(i, self.ids) for i in self.ids}
        self.alive: dict[NodeId, bool] = dict.fromkeys(self.ids, True)
        self.now = 0
        self.events_processed = 0
        self.trace: list[TraceEvent] = []
        self.history: list[TimedAction] = []
        # Recorded actions still to apply, oldest first (see schedule()).
        self._scheduled: deque[TimedAction] = deque()
        self.inflight: dict[int, InFlight] = {}
        # Each node's running election timer as (started, deadline), for drawing it.
        self.election_timer: dict[NodeId, tuple[int, int] | None] = dict.fromkeys(self.ids)
        self.latency_us = (to_us(config.latency_min_ms), to_us(config.latency_max_ms))
        self.loss = config.loss
        self.cut: set[tuple[NodeId, NodeId]] = set()
        self.partition: tuple[NodeId, ...] | None = None
        self.observers: list[Observer] = []
        self._queue: list[tuple[int, int, _Payload]] = []
        self._seq = 0
        self._timer_generation: dict[tuple[NodeId, TimerKind], int] = {}
        self._next_message_id = 1
        self._next_request_id = 1
        for node in self.ids:
            self._reset_timer(node, TimerKind.ELECTION)

    # -- running -------------------------------------------------------------

    def step(self) -> bool:
        """Process the next event. Returns False if nothing is left to happen."""
        if self._peek_live() is None:
            return False
        time_us, _, payload = heapq.heappop(self._queue)
        self.now = time_us
        self.events_processed += 1
        self._process(payload)
        self._notify()
        return True

    def advance_to(self, time_us: int) -> None:
        """Process every event and scheduled action up to `time_us`, then move the clock there."""
        while True:
            head = self._peek_live()
            if self._scheduled and self._apply_scheduled(head, time_us):
                continue
            if head is None or head > time_us:
                break
            self.step()
        self.now = max(self.now, time_us)

    def next_due_us(self) -> int | None:
        """When the next event or scheduled action happens, if anything is left."""
        head = self._peek_live()
        if not self._scheduled:
            return head
        timed = self._scheduled[0]
        if timed.after_events is not None and self.events_processed < timed.after_events:
            return head
        return timed.time_us if head is None else min(head, max(timed.time_us, self.now))

    def apply(self, action: Action) -> None:
        """Apply an action now, and record it so the run can be replayed."""
        self.history.append(TimedAction(self.now, action, self.events_processed))
        self._apply(action)
        self._notify()

    def schedule(self, actions: list[TimedAction]) -> None:
        """Apply these recorded actions at their times as the run advances: a replay.

        An action with `after_events` is applied exactly once that many events have
        been processed, so a run replays the same even when several events share a
        timestamp; one without is applied after every event at or before its time.
        """
        self._scheduled.extend(actions)

    def replay(self, actions: list[TimedAction], until_us: int) -> None:
        """Run from the start with these actions, then on to `until_us`."""
        self.schedule(actions)
        self.advance_to(until_us)
        if self._scheduled:
            raise ValueError("action history runs past the end of the replay")

    def _apply_scheduled(self, head: int | None, limit_us: int) -> bool:
        """Apply the next scheduled action if it is due by `limit_us`; return whether it was."""
        timed = self._scheduled[0]
        if timed.after_events is not None:
            if self.events_processed > timed.after_events or self.now > timed.time_us:
                raise ValueError("action history does not match this seed")
            if self.events_processed < timed.after_events:
                if head is None:
                    raise ValueError("action history has more events than the run")
                return False
        elif head is not None and head <= timed.time_us:
            return False
        if timed.time_us > limit_us:
            return False
        self._scheduled.popleft()
        self.now = max(self.now, timed.time_us)
        self.apply(timed.action)
        return True

    # -- network -------------------------------------------------------------

    def link_up(self, a: NodeId, b: NodeId) -> bool:
        if (min(a, b), max(a, b)) in self.cut:
            return False
        return self.partition is None or (a in self.partition) == (b in self.partition)

    def links(self) -> list[tuple[NodeId, NodeId]]:
        return [(a, b) for a in self.ids for b in self.ids if a < b]

    # -- internals -----------------------------------------------------------

    def _notify(self) -> None:
        for observer in self.observers:
            observer(self)

    def _schedule(self, time_us: int, payload: _Payload) -> None:
        self._seq += 1
        heapq.heappush(self._queue, (time_us, self._seq, payload))

    def _live(self, payload: _Payload) -> bool:
        match payload:
            case _Timer(node=node, kind=kind, generation=generation):
                return self.alive[node] and self._timer_generation[(node, kind)] == generation
            case _Deliver(message_id=mid):
                return mid in self.inflight and self.inflight[mid].lost_us is None
            case _Lose(message_id=mid):
                return mid in self.inflight

    def _peek_live(self) -> int | None:
        """Discard cancelled events at the front of the queue; return the next live event's time."""
        while self._queue:
            time_us, _, payload = self._queue[0]
            if self._live(payload):
                return time_us
            heapq.heappop(self._queue)
        return None

    def next_event_ms(self) -> float | None:
        head = self._peek_live()
        return None if head is None else to_ms(head)

    def _log(
        self, kind: str, text: str, nodes: tuple[NodeId, ...], message: InFlight | None = None
    ) -> None:
        info = message.to_json() if message is not None else None
        self.trace.append(TraceEvent(len(self.trace), self.now, kind, text, nodes, info))

    def _process(self, payload: _Payload) -> None:
        match payload:
            case _Timer(node=node, kind=TimerKind.ELECTION):
                self.election_timer[node] = None
                self._run(node, ElectionTimeout())
            case _Timer(node=node, kind=TimerKind.HEARTBEAT):
                self._run(node, HeartbeatTimeout())
            case _Deliver(message_id=mid):
                m = self.inflight.pop(mid)
                if not self.alive[m.dst]:
                    m.lost_us, m.loss_reason = self.now, LossReason.NODE_DOWN
                    self._log(
                        MESSAGE_LOST,
                        f"{name(m.dst)} is down, so {self._what(m)} was lost",
                        (m.src, m.dst),
                        m,
                    )
                    return
                self._log(
                    MESSAGE_DELIVERED, f"{name(m.dst)} received {self._what(m)}", (m.src, m.dst), m
                )
                self._run(m.dst, Receive(m.src, m.message))
            case _Lose(message_id=mid):
                m = self.inflight.pop(mid)
                self._log(MESSAGE_LOST, self._lost_text(m), (m.src, m.dst), m)

    def _what(self, m: InFlight) -> str:
        return f"{name(m.src)}'s {message_label(m.message)}"

    def _lost_text(self, m: InFlight) -> str:
        why = (
            "the link is cut" if m.loss_reason is LossReason.LINK_CUT else "the network dropped it"
        )
        return f"{self._what(m)} to {name(m.dst)} was lost: {why}"

    def _run(self, node: NodeId, event: Event) -> None:
        result = step(self.nodes[node], event)
        self.nodes[node] = result.state
        size = len(self.ids)
        for note in result.notes:
            kind, text, nodes = note_text(node, note, size)
            self._log(kind, text, nodes)
        for effect in result.effects:
            match effect:
                case Send(dst=dst, message=message):
                    self._send(node, dst, message)
                case ResetElectionTimer():
                    self._reset_timer(node, TimerKind.ELECTION)
                case StopElectionTimer():
                    self._stop_timer(node, TimerKind.ELECTION)
                case ResetHeartbeatTimer():
                    self._reset_timer(node, TimerKind.HEARTBEAT)
                case StopHeartbeatTimer():
                    self._stop_timer(node, TimerKind.HEARTBEAT)
                case ClientReply():
                    hint = () if effect.leader_hint is None else (effect.leader_hint,)
                    self._log("client", client_reply_text(node, effect), (node, *hint))

    def _send(self, src: NodeId, dst: NodeId, message: Message) -> None:
        lo, hi = self.latency_us
        latency = self.rng.randint(lo, hi)
        roll = self.rng.random()
        where = self.rng.uniform(0.25, 0.75)
        m = InFlight(
            self._next_message_id, src, dst, message, kind_of(message), self.now, self.now + latency
        )
        self._next_message_id += 1
        if not self.link_up(src, dst):
            # Lost where the link is cut, drawn halfway along it.
            m.lost_us, m.loss_reason = self.now + latency // 2, LossReason.LINK_CUT
        elif roll < self.loss:
            m.lost_us, m.loss_reason = self.now + round(latency * where), LossReason.PACKET_LOSS
        self.inflight[m.id] = m
        if m.lost_us is None:
            self._schedule(m.arrive_us, _Deliver(m.id))
        else:
            self._schedule(m.lost_us, _Lose(m.id))
        self._log(
            MESSAGE_SENT, f"{name(src)} sent {name(dst)} {message_label(message)}", (src, dst), m
        )

    def _reset_timer(self, node: NodeId, kind: TimerKind) -> None:
        key = (node, kind)
        generation = self._timer_generation.get(key, 0) + 1
        self._timer_generation[key] = generation
        if kind is TimerKind.ELECTION:
            duration = self.rng.randint(
                to_us(self.config.election_min_ms), to_us(self.config.election_max_ms)
            )
            self.election_timer[node] = (self.now, self.now + duration)
        else:
            duration = to_us(self.config.heartbeat_ms)
        self._schedule(self.now + duration, _Timer(node, kind, generation))

    def _stop_timer(self, node: NodeId, kind: TimerKind) -> None:
        key = (node, kind)
        self._timer_generation[key] = self._timer_generation.get(key, 0) + 1
        if kind is TimerKind.ELECTION:
            self.election_timer[node] = None

    def _drop_messages_on_cut_links(self) -> None:
        for mid in sorted(self.inflight):
            m = self.inflight[mid]
            if m.lost_us is None and not self.link_up(m.src, m.dst):
                m.lost_us, m.loss_reason = self.now, LossReason.LINK_CUT
                del self.inflight[mid]
                self._log(MESSAGE_LOST, self._lost_text(m), (m.src, m.dst), m)

    def _check_node(self, node: NodeId) -> None:
        if node not in self.alive:
            raise ValueError(f"there is no S{node}")

    def _apply(self, action: Action) -> None:
        match action:
            case KillNode(node=node):
                self._check_node(node)
                if not self.alive[node]:
                    return
                self.alive[node] = False
                self._stop_timer(node, TimerKind.ELECTION)
                self._stop_timer(node, TimerKind.HEARTBEAT)
                self._log("crash", f"{name(node)} crashed", (node,))
            case RestartNode(node=node):
                self._check_node(node)
                if self.alive[node]:
                    return
                self.nodes[node] = restarted(self.nodes[node])
                self.alive[node] = True
                self._reset_timer(node, TimerKind.ELECTION)
                s = self.nodes[node]
                self._log(
                    "restart",
                    f"{name(node)} restarted in term {s.current_term} with {len(s.log)} log "
                    "entries; its commit index and key-value store start empty",
                    (node,),
                )
            case CutLink(a=a, b=b) | RestoreLink(a=a, b=b):
                self._check_node(a)
                self._check_node(b)
                if a == b:
                    raise ValueError("a link joins two different nodes")
                key = (min(a, b), max(a, b))
                if isinstance(action, CutLink):
                    if key in self.cut:
                        return
                    self.cut.add(key)
                    self._log("network", f"Link {name(key[0])}-{name(key[1])} cut", key)
                    self._drop_messages_on_cut_links()
                elif key in self.cut:
                    self.cut.remove(key)
                    self._log("network", f"Link {name(key[0])}-{name(key[1])} restored", key)
            case Partition(group=group):
                for node in group:
                    self._check_node(node)
                side = tuple(sorted(set(group)))
                if not 0 < len(side) < len(self.ids):
                    raise ValueError("a partition needs nodes on both sides")
                self.partition = side
                other = tuple(n for n in self.ids if n not in side)
                self._log(
                    "network",
                    f"The network split into {{{', '.join(map(name, side))}}} and "
                    f"{{{', '.join(map(name, other))}}}",
                    self.ids,
                )
                self._drop_messages_on_cut_links()
            case Heal():
                if self.partition is not None:
                    self.partition = None
                    self._log("network", "The partition healed", self.ids)
            case ClientCommand(node=node, key=key, value=value):
                self._check_node(node)
                command = Command(key, value)
                if not self.alive[node]:
                    self._log("client", f"{name(node)} is down, so {command} went nowhere", (node,))
                    return
                request = ClientRequest(self._next_request_id, command)
                self._next_request_id += 1
                self._log("client", f"A client sent {command} to {name(node)}", (node,))
                self._run(node, request)
            case SetLatency(min_ms=lo, max_ms=hi):
                if not 0 <= lo <= hi:
                    raise ValueError("latency must satisfy 0 <= min <= max")
                self.latency_us = (to_us(lo), to_us(hi))
                self._log("network", f"One-way latency is now {lo:g}-{hi:g} ms", ())
            case SetLoss(rate=rate):
                if not 0 <= rate <= 1:
                    raise ValueError("loss must be between 0 and 1")
                self.loss = rate
                self._log("network", f"Packet loss is now {rate:.0%}", ())
            case Caption(text=text, nodes=nodes):
                self._log("caption", text, nodes)

    # -- state for viewers ----------------------------------------------------

    def leaders(self) -> list[NodeState]:
        """Running nodes that believe they lead, newest term first."""
        found = [s for i, s in self.nodes.items() if self.alive[i] and s.role is Role.LEADER]
        return sorted(found, key=lambda s: (-s.current_term, s.id))

    def reach(self, node: NodeId) -> int:
        """How many running servers `node` can talk to directly, itself included."""
        return 1 + sum(1 for p in self.ids if p != node and self.alive[p] and self.link_up(node, p))

    def majority_connected(self) -> bool:
        """Some running server can reach a majority, so an election can succeed."""
        majority = len(self.ids) // 2 + 1
        return any(self.alive[n] and self.reach(n) >= majority for n in self.ids)

    def committing_leader(self) -> NodeState | None:
        """The leader that can commit writes right now, if any: it reaches a
        majority of running servers whose terms are not ahead of its own."""
        majority = len(self.ids) // 2 + 1
        for leader in self.leaders():
            peers = sum(
                1
                for p in self.ids
                if p != leader.id
                and self.alive[p]
                and self.link_up(leader.id, p)
                and self.nodes[p].current_term <= leader.current_term
            )
            if 1 + peers >= majority:
                return leader
        return None

    def status(self) -> dict[str, Any]:
        leaders = self.leaders()
        committing = self.committing_leader()
        connected = self.majority_connected()
        if not leaders:
            if not connected:
                summary = (
                    "No leader, and none can be elected until a majority can communicate again."
                )
            elif any(self.alive[i] and s.role is Role.CANDIDATE for i, s in self.nodes.items()):
                summary = "No leader yet: an election is under way."
            else:
                summary = "No leader yet: waiting for a server's election timer to run out."
        elif committing is None:
            summary = (
                f"{name(leaders[0].id)} thinks it leads term {leaders[0].current_term}, "
                "but it can't reach a majority, so nothing can commit."
            )
        else:
            summary = (
                f"{name(committing.id)} leads term {committing.current_term} and can commit writes."
            )
            stale = [s for s in leaders if s.id != committing.id]
            if stale:
                summary += " " + " ".join(
                    f"{name(s.id)} still thinks it leads term {s.current_term}, which is fine: "
                    "its term is older, so it can't commit anything."
                    for s in stale
                )
        return {
            "leaders": [{"id": s.id, "term": s.current_term} for s in leaders],
            "committing_leader": None if committing is None else committing.id,
            "majority_connected": connected,
            "can_commit": committing is not None,
            "summary": summary,
        }

    def snapshot(self) -> dict[str, Any]:
        nodes = []
        for i in self.ids:
            s = self.nodes[i]
            timer = self.election_timer[i]
            leading = s.role is Role.LEADER
            nodes.append(
                {
                    "id": i,
                    "alive": self.alive[i],
                    "role": str(s.role),
                    "term": s.current_term,
                    "voted_for": s.voted_for,
                    "leader_id": s.leader_id,
                    "commit_index": s.commit_index,
                    "last_applied": s.last_applied,
                    "log": [{"term": e.term, "command": str(e.command)} for e in s.log],
                    "kv": dict(sorted(s.kv.items())),
                    "next_index": {str(p): v for p, v in s.next_index.items()} if leading else None,
                    "match_index": {str(p): v for p, v in s.match_index.items()}
                    if leading
                    else None,
                    "election_timer": None
                    if timer is None or not self.alive[i]
                    else {"start_ms": to_ms(timer[0]), "deadline_ms": to_ms(timer[1])},
                }
            )
        return {
            "time_ms": to_ms(self.now),
            "events_processed": self.events_processed,
            "seed": self.config.seed,
            "latency_ms": [to_ms(self.latency_us[0]), to_ms(self.latency_us[1])],
            "loss": self.loss,
            "nodes": nodes,
            "links": [
                {"a": a, "b": b, "cut": (a, b) in self.cut, "up": self.link_up(a, b)}
                for a, b in self.links()
            ],
            "partition": None if self.partition is None else list(self.partition),
            "messages": [self.inflight[mid].to_json() for mid in sorted(self.inflight)],
            "status": self.status(),
        }
