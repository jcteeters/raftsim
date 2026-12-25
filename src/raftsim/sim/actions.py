"""What a visitor (or a test, or a scenario) can do to a running cluster.

Each action converts to and from plain JSON, so the browser can send it and an
action history can be saved and replayed exactly.
"""

from dataclasses import dataclass
from typing import Any

from raftsim.raft.messages import NodeId


@dataclass(frozen=True, slots=True)
class KillNode:
    node: NodeId


@dataclass(frozen=True, slots=True)
class RestartNode:
    node: NodeId


@dataclass(frozen=True, slots=True)
class CutLink:
    a: NodeId
    b: NodeId


@dataclass(frozen=True, slots=True)
class RestoreLink:
    a: NodeId
    b: NodeId


@dataclass(frozen=True, slots=True)
class Partition:
    """Split the network in two: `group` on one side, every other node on the other."""

    group: tuple[NodeId, ...]


@dataclass(frozen=True, slots=True)
class Heal:
    """Remove the partition (cut links stay cut)."""


@dataclass(frozen=True, slots=True)
class ClientCommand:
    node: NodeId
    key: str
    value: str


@dataclass(frozen=True, slots=True)
class SetLatency:
    min_ms: float
    max_ms: float


@dataclass(frozen=True, slots=True)
class SetLoss:
    rate: float


@dataclass(frozen=True, slots=True)
class Caption:
    """A caption in the trace, changing nothing: how a guided scenario explains each step.

    Recording captions as actions keeps a scenario run replayable from its history alone.
    """

    text: str
    nodes: tuple[NodeId, ...] = ()


type Action = (
    KillNode
    | RestartNode
    | CutLink
    | RestoreLink
    | Partition
    | Heal
    | ClientCommand
    | SetLatency
    | SetLoss
    | Caption
)


@dataclass(frozen=True, slots=True)
class TimedAction:
    """An action and when it happened.

    `after_events` pins it exactly: it was applied once that many events had been
    processed, so a replay matches even when several events share a timestamp.
    Without it (hand-written or generated schedules), it is applied after every
    event at or before `time_us`.
    """

    time_us: int
    action: Action
    after_events: int | None = None


def action_to_json(action: Action) -> dict[str, Any]:
    match action:
        case KillNode(node=n):
            return {"type": "kill", "node": n}
        case RestartNode(node=n):
            return {"type": "restart", "node": n}
        case CutLink(a=a, b=b):
            return {"type": "cut", "a": a, "b": b}
        case RestoreLink(a=a, b=b):
            return {"type": "restore", "a": a, "b": b}
        case Partition(group=group):
            return {"type": "partition", "group": list(group)}
        case Heal():
            return {"type": "heal"}
        case ClientCommand(node=n, key=k, value=v):
            return {"type": "command", "node": n, "key": k, "value": v}
        case SetLatency(min_ms=lo, max_ms=hi):
            return {"type": "latency", "min_ms": lo, "max_ms": hi}
        case SetLoss(rate=r):
            return {"type": "loss", "rate": r}
        case Caption(text=text, nodes=nodes):
            return {"type": "caption", "text": text, "nodes": list(nodes)}


def action_from_json(data: dict[str, Any]) -> Action:
    match data["type"]:
        case "kill":
            return KillNode(int(data["node"]))
        case "restart":
            return RestartNode(int(data["node"]))
        case "cut":
            return CutLink(int(data["a"]), int(data["b"]))
        case "restore":
            return RestoreLink(int(data["a"]), int(data["b"]))
        case "partition":
            return Partition(tuple(sorted(int(n) for n in data["group"])))
        case "heal":
            return Heal()
        case "command":
            return ClientCommand(int(data["node"]), str(data["key"]), str(data["value"]))
        case "latency":
            return SetLatency(float(data["min_ms"]), float(data["max_ms"]))
        case "loss":
            return SetLoss(float(data["rate"]))
        case "caption":
            return Caption(str(data["text"]), tuple(int(n) for n in data.get("nodes", ())))
        case other:
            raise ValueError(f"unknown action type {other!r}")


def timed_to_json(timed: TimedAction) -> dict[str, Any]:
    out: dict[str, Any] = {"time_us": timed.time_us, **action_to_json(timed.action)}
    if timed.after_events is not None:
        out["after_events"] = timed.after_events
    return out


def timed_from_json(data: dict[str, Any]) -> TimedAction:
    fields = {k: v for k, v in data.items() if k not in ("time_us", "after_events")}
    after = data.get("after_events")
    return TimedAction(
        int(data["time_us"]), action_from_json(fields), None if after is None else int(after)
    )
