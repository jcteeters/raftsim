"""Simulation settings. Times are given in simulated milliseconds."""

from dataclasses import asdict, dataclass
from typing import Any

# The simulator counts time in whole simulated microseconds, so the event order
# never depends on floating-point rounding.
US_PER_MS = 1000

NODE_COUNTS = (3, 5, 7)


@dataclass(frozen=True, slots=True)
class Config:
    nodes: int = 5
    seed: int = 1
    latency_min_ms: float = 10
    latency_max_ms: float = 20
    heartbeat_ms: float = 50
    election_min_ms: float = 150
    election_max_ms: float = 300
    # Chance that any one message is lost in the network (0 to 1).
    loss: float = 0.0

    def __post_init__(self) -> None:
        if self.nodes not in NODE_COUNTS:
            raise ValueError(f"nodes must be one of {NODE_COUNTS}, not {self.nodes}")
        if not 0 <= self.latency_min_ms <= self.latency_max_ms:
            raise ValueError("latency must satisfy 0 <= min <= max")
        if not 0 < self.election_min_ms <= self.election_max_ms:
            raise ValueError("election timeout must satisfy 0 < min <= max")
        if self.heartbeat_ms <= 0:
            raise ValueError("heartbeat must be positive")
        if not 0 <= self.loss <= 1:
            raise ValueError("loss must be between 0 and 1")

    def to_json(self) -> dict[str, Any]:
        return asdict(self)

    @staticmethod
    def from_json(data: dict[str, Any]) -> Config:
        return Config(**data)


def to_us(ms: float) -> int:
    return round(ms * US_PER_MS)


def to_ms(us: int) -> float:
    return us / US_PER_MS
