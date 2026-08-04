from __future__ import annotations

import fcntl
import json
import logging
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from app.clients.compose import ComposeScaleBackend
from app.clients.kafka import ConfluentKafkaLagClient
from app.core.config import Settings
from app.core.protocols import KafkaObservation, LagProvider, ScaleBackend

LOGGER = logging.getLogger("ugc-etl-scaler")


@dataclass(frozen=True)
class ScalePolicy:
    min_workers: int = 1
    max_workers: int = 4
    single_worker_throughput: int = 150_000
    additional_worker_throughput: int = 15_000
    target_drain_seconds: float = 600.0
    target_utilization: float = 0.8
    scale_down_utilization: float = 0.6

    def validate(self) -> None:
        if self.min_workers < 1:
            raise ValueError("worker bounds must satisfy min_workers >= 1")
        if self.max_workers < self.min_workers:
            raise ValueError("worker bounds must satisfy max_workers >= min_workers")
        if self.single_worker_throughput <= 0:
            raise ValueError("single_worker_throughput must be greater than 0")
        if self.additional_worker_throughput <= 0:
            raise ValueError("additional_worker_throughput must be greater than 0")
        if self.target_drain_seconds <= 0:
            raise ValueError("target_drain_seconds must be greater than 0")
        if not 0 < self.target_utilization < 1:
            raise ValueError("target_utilization must satisfy 0 < value < 1")
        if not 0 < self.scale_down_utilization < 1:
            raise ValueError("scale_down_utilization must satisfy 0 < value < 1")
        if self.scale_down_utilization >= self.target_utilization:
            raise ValueError("scale_down_utilization must be lower than target_utilization")

    def raw_capacity(self, workers: int) -> float:
        return float(self.single_worker_throughput) + (
            float(self.additional_worker_throughput) * float(max(0, workers - 1))
        )

    def usable_capacity(self, workers: int, utilization: float) -> float:
        return self.raw_capacity(workers) * utilization

    def required_rate(self, incoming_rate: float, total_lag: int) -> float:
        return float(incoming_rate) + (float(total_lag) / self.target_drain_seconds)

    def effective_max_workers(self, partition_count: int) -> int:
        if partition_count < 1:
            raise ValueError("partition_count must be at least 1")
        return min(self.max_workers, partition_count)


@dataclass(frozen=True)
class ScalerState:
    last_scaled_at: float = 0.0
    observation_timestamp: float | None = None
    high_watermarks: dict[str, int] = field(default_factory=dict)


def desired_workers(
    current: int, required_rate: float, partition_count: int, policy: ScalePolicy
) -> int:
    """Scale up to demand target quickly; scale down gradually with hysteresis."""
    if current < policy.min_workers:
        return policy.min_workers

    effective_max_workers = policy.effective_max_workers(partition_count)
    if effective_max_workers < policy.min_workers:
        raise ValueError(
            "effective max workers is below minimum "
            f"({effective_max_workers} < {policy.min_workers})"
        )

    if current > effective_max_workers:
        return current - 1

    current_capacity = policy.usable_capacity(current, policy.target_utilization)
    if required_rate > current_capacity:
        for workers in range(current + 1, effective_max_workers + 1):
            if required_rate <= policy.usable_capacity(workers, policy.target_utilization):
                return workers
        return effective_max_workers

    if current > policy.min_workers:
        previous_capacity = policy.usable_capacity(current - 1, policy.scale_down_utilization)
        if required_rate <= previous_capacity:
            return current - 1

    return current


def _read_observation_timestamp(raw_state: dict[str, object]) -> float | None:
    raw_timestamp = raw_state.get("observation_timestamp")
    if raw_timestamp is None:
        return None
    try:
        timestamp = float(raw_timestamp)
    except (TypeError, ValueError):
        return None
    return timestamp if timestamp >= 0 else None


def _read_high_watermarks(raw_state: dict[str, object]) -> dict[str, int]:
    raw_high_watermarks = raw_state.get("high_watermarks")
    if not isinstance(raw_high_watermarks, dict):
        return {}

    parsed: dict[str, int] = {}
    for key, value in raw_high_watermarks.items():
        if not isinstance(key, str):
            return {}
        try:
            parsed_value = int(value)
        except (TypeError, ValueError):
            return {}
        if parsed_value < 0:
            return {}
        parsed[key] = parsed_value
    return parsed


def read_scaler_state(state_file: Path) -> ScalerState:
    try:
        data = json.loads(state_file.read_text())
    except (FileNotFoundError, ValueError, TypeError, json.JSONDecodeError):
        return ScalerState()

    if not isinstance(data, dict):
        return ScalerState()

    try:
        last_scaled_at = float(data.get("last_scaled_at", 0.0))
    except (TypeError, ValueError):
        return ScalerState()

    if last_scaled_at < 0:
        last_scaled_at = 0.0

    observation_timestamp = _read_observation_timestamp(data)
    high_watermarks = _read_high_watermarks(data)
    if observation_timestamp is None or not high_watermarks:
        return ScalerState(last_scaled_at=last_scaled_at)

    return ScalerState(
        last_scaled_at=last_scaled_at,
        observation_timestamp=observation_timestamp,
        high_watermarks=high_watermarks,
    )


def write_scaler_state(state_file: Path, state: ScalerState) -> None:
    state_file.parent.mkdir(parents=True, exist_ok=True)
    temporary = state_file.with_suffix(".tmp")
    payload = {
        "last_scaled_at": state.last_scaled_at,
        "observation_timestamp": state.observation_timestamp,
        "high_watermarks": state.high_watermarks,
    }
    temporary.write_text(json.dumps(payload))
    temporary.replace(state_file)


def estimate_incoming_rate(
    current_observation: KafkaObservation,
    current_timestamp: float,
    previous_state: ScalerState,
) -> float | None:
    if previous_state.observation_timestamp is None or not previous_state.high_watermarks:
        return None

    elapsed = current_timestamp - previous_state.observation_timestamp
    if elapsed <= 0:
        return None

    shared_partitions = set(current_observation.high_watermarks).intersection(
        previous_state.high_watermarks
    )
    if not shared_partitions:
        return None

    total_delta = 0
    for partition in shared_partitions:
        current_high = current_observation.high_watermarks[partition]
        previous_high = previous_state.high_watermarks[partition]
        total_delta += max(0, current_high - previous_high)

    return total_delta / elapsed


@contextmanager
def exclusive_lock(lock_file: Path) -> Generator[None]:
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    with lock_file.open("w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("another scaler run is still active") from exc
        yield


def _build_policy(settings: Settings) -> ScalePolicy:
    policy = ScalePolicy(
        min_workers=settings.min_workers,
        max_workers=settings.max_workers,
        single_worker_throughput=settings.single_worker_throughput,
        additional_worker_throughput=settings.additional_worker_throughput,
        target_drain_seconds=settings.target_drain_seconds,
        target_utilization=settings.target_utilization,
        scale_down_utilization=settings.scale_down_utilization,
    )
    policy.validate()
    return policy


def run_scaler(
    settings: Settings,
    lag_provider: LagProvider | None = None,
    scale_backend: ScaleBackend | None = None,
) -> int:
    """Run one scaling decision."""

    policy = _build_policy(settings)
    lag_provider = lag_provider or ConfluentKafkaLagClient(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.group_id,
        topics=settings.topics,
        timeout_seconds=settings.kafka_timeout_seconds,
    )
    scale_backend = scale_backend or ComposeScaleBackend(
        project_dir=settings.project_dir,
        compose_file=settings.compose_file,
        service=settings.service,
        command_timeout_seconds=settings.command_timeout_seconds,
    )

    lock_file = settings.state_file.with_suffix(".lock")
    with exclusive_lock(lock_file):
        return _execute_scaling_cycle(settings, policy, lag_provider, scale_backend)


def _execute_scaling_cycle(
    settings: Settings,
    policy: ScalePolicy,
    lag_provider: LagProvider,
    scale_backend: ScaleBackend,
) -> int:
    replica_state = scale_backend.replica_state()
    current = replica_state.running_replicas
    if replica_state.has_transitioning_replicas:
        LOGGER.info("Service has transitioning replicas; skipping this run.")
        return 0

    if current < policy.min_workers:
        return _restore_min_workers(settings, policy, scale_backend)

    return _scale_from_demand(settings, policy, lag_provider, scale_backend, current)


def _restore_min_workers(
    settings: Settings,
    policy: ScalePolicy,
    scale_backend: ScaleBackend,
) -> int:
    LOGGER.warning("Worker count is below minimum; restoring %d.", policy.min_workers)
    scale_backend.scale(policy.min_workers, settings.dry_run)
    if not settings.dry_run:
        write_scaler_state(
            settings.state_file,
            ScalerState(last_scaled_at=time.time()),
        )
    return 0


def _scale_from_demand(
    settings: Settings,
    policy: ScalePolicy,
    lag_provider: LagProvider,
    scale_backend: ScaleBackend,
    current: int,
) -> int:
    previous_state = read_scaler_state(settings.state_file)
    observation = lag_provider.observe()
    now: float = time.time()
    incoming_rate = estimate_incoming_rate(observation, now, previous_state)
    baseline_state = ScalerState(
        last_scaled_at=previous_state.last_scaled_at,
        observation_timestamp=now,
        high_watermarks=observation.high_watermarks,
    )

    if incoming_rate is None:
        LOGGER.info("No prior watermark baseline; skipping demand-based scaling for this run.")
        if not settings.dry_run:
            write_scaler_state(settings.state_file, baseline_state)
        return 0

    required_rate = policy.required_rate(incoming_rate, observation.total_lag)
    target = desired_workers(current, required_rate, observation.partition_count, policy)
    LOGGER.info(
        (
            "Consumer lag=%d incoming_rate=%.2f required_rate=%.2f "
            "partitions=%d current=%d target=%d"
        ),
        observation.total_lag,
        incoming_rate,
        required_rate,
        observation.partition_count,
        current,
        target,
    )
    if target == current:
        if not settings.dry_run:
            write_scaler_state(settings.state_file, baseline_state)
        return 0

    elapsed = now - previous_state.last_scaled_at
    if elapsed < settings.cooldown_seconds:
        LOGGER.info(
            "Scaling suppressed by cooldown; %.0f seconds remain.",
            settings.cooldown_seconds - elapsed,
        )
        if not settings.dry_run:
            write_scaler_state(settings.state_file, baseline_state)
        return 0

    scale_backend.scale(target, settings.dry_run)
    if not settings.dry_run:
        write_scaler_state(
            settings.state_file,
            ScalerState(
                last_scaled_at=now,
                observation_timestamp=now,
                high_watermarks=observation.high_watermarks,
            ),
        )
    return 0
