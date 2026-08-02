from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class ReplicaState:
    running_replicas: int
    has_transitioning_replicas: bool


@dataclass(frozen=True)
class KafkaObservation:
    total_lag: int
    partition_count: int
    high_watermarks: dict[str, int]


class LagProvider(Protocol):
    def observe(self) -> KafkaObservation:
        ...


class ScaleBackend(Protocol):
    def replica_state(self) -> ReplicaState:
        ...

    def scale(self, workers: int, dry_run: bool) -> None:
        ...
