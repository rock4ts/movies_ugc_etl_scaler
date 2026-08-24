import importlib
import json
import subprocess
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.clients.compose import ComposeCommandError, ComposeScaleBackend
from app.clients.kafka import ConfluentKafkaLagClient
from app.core.config import Settings, get_settings
from app.core.protocols import KafkaObservation, ReplicaState
from app.services.scaler import (
    ScalePolicy,
    ScalerState,
    desired_workers,
    estimate_incoming_rate,
    exclusive_lock,
    read_scaler_state,
    run_scaler,
    write_scaler_state,
)


def _write_compose_file(root: Path, name: str = "docker-compose.yml") -> Path:
    compose_file = root / name
    compose_file.write_text("services: {}\n")
    return compose_file


def make_settings(tmp_path: Path, **overrides: object) -> Settings:
    _write_compose_file(tmp_path)
    values: dict[str, object] = {
        "project_dir": tmp_path,
        "compose_file": "docker-compose.yml",
        "state_file": tmp_path / "state.json",
    }
    values.update(overrides)
    return Settings(**values)


def make_observation(
    lag: int,
    partition_count: int = 6,
    high_watermarks: dict[str, int] | None = None,
) -> KafkaObservation:
    return KafkaObservation(
        total_lag=lag,
        partition_count=partition_count,
        high_watermarks=high_watermarks or {"ugc-events:0": 0},
    )


def test_policy_validation_rejects_invalid_bounds() -> None:
    with pytest.raises(ValueError, match="min_workers >= 1"):
        ScalePolicy(min_workers=0).validate()
    with pytest.raises(ValueError, match="max_workers >= min_workers"):
        ScalePolicy(min_workers=2, max_workers=1).validate()


def test_policy_validation_rejects_invalid_capacity_settings() -> None:
    with pytest.raises(ValueError, match="single_worker_throughput"):
        ScalePolicy(single_worker_throughput=0).validate()
    with pytest.raises(ValueError, match="additional_worker_throughput"):
        ScalePolicy(additional_worker_throughput=0).validate()
    with pytest.raises(ValueError, match="target_drain_seconds"):
        ScalePolicy(target_drain_seconds=0).validate()
    with pytest.raises(ValueError, match="scale_down_utilization must be lower"):
        ScalePolicy(scale_down_utilization=0.8, target_utilization=0.8).validate()


def test_desired_workers_scales_up_directly_to_target() -> None:
    policy = ScalePolicy()
    required_rate = 150_000
    assert (
        desired_workers(current=1, required_rate=required_rate, partition_count=6, policy=policy)
        == 4
    )


def test_desired_workers_scales_down_one_worker_with_hysteresis() -> None:
    policy = ScalePolicy()
    required_rate = 90_000
    assert (
        desired_workers(current=4, required_rate=required_rate, partition_count=6, policy=policy)
        == 3
    )


def test_desired_workers_returns_cap_when_overloaded() -> None:
    policy = ScalePolicy(max_workers=4)
    assert desired_workers(current=2, required_rate=300_000, partition_count=10, policy=policy) == 4


def test_desired_workers_rejects_effective_cap_below_minimum() -> None:
    policy = ScalePolicy(min_workers=3, max_workers=4)
    with pytest.raises(ValueError, match="effective max workers is below minimum"):
        desired_workers(current=3, required_rate=10_000, partition_count=2, policy=policy)


def test_estimate_incoming_rate_uses_shared_non_negative_deltas() -> None:
    previous_state = ScalerState(
        last_scaled_at=0.0,
        observation_timestamp=10.0,
        high_watermarks={"a:0": 100, "a:1": 100},
    )
    current_observation = make_observation(
        lag=0,
        high_watermarks={"a:0": 160, "a:1": 80, "b:0": 999},
    )
    incoming_rate = estimate_incoming_rate(
        current_observation, current_timestamp=20.0, previous_state=previous_state
    )
    assert incoming_rate == 6.0


def test_lock_prevents_overlapping_runs(tmp_path: Path) -> None:
    lock_path = tmp_path / "scale.lock"
    with (
        exclusive_lock(lock_path),
        pytest.raises(RuntimeError, match="still active"),
        exclusive_lock(lock_path),
    ):
        pass


def test_settings_load_unprefixed_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_compose_file(tmp_path)
    monkeypatch.setenv("PROJECT_DIR", str(tmp_path))
    monkeypatch.setenv("COMPOSE_FILE", "docker-compose.yml")
    monkeypatch.setenv("MIN_WORKERS", "2")
    monkeypatch.setenv("DRY_RUN", "true")
    settings = Settings()
    assert settings.project_dir == tmp_path
    assert settings.min_workers == 2
    assert settings.dry_run is True


@pytest.mark.parametrize(
    "overrides",
    [
        {"service": "   "},
        {"group_id": "   "},
        {"kafka_bootstrap_servers": ""},
        {"compose_file": " "},
    ],
)
def test_settings_reject_empty_critical_values(tmp_path: Path, overrides: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="non-empty"):
        make_settings(tmp_path, **overrides)


@pytest.mark.parametrize(
    "overrides",
    [
        {"target_utilization": 1.0},
        {"scale_down_utilization": 0.0},
        {"scale_down_utilization": 0.85, "target_utilization": 0.8},
        {"max_workers": 1, "min_workers": 2},
    ],
)
def test_settings_reject_invalid_thresholds(tmp_path: Path, overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        make_settings(tmp_path, **overrides)


def test_settings_reject_missing_project_dir(tmp_path: Path) -> None:
    with pytest.raises(ValidationError, match="PROJECT_DIR does not exist"):
        Settings(project_dir=tmp_path / "missing", compose_file="docker-compose.yml")


def test_settings_reject_missing_compose_file(tmp_path: Path) -> None:
    with pytest.raises(ValidationError, match="compose file does not exist"):
        Settings(project_dir=tmp_path, compose_file="missing.yml")


def test_settings_topics_property_rejects_empty(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, kafka_topics=" , ")
    with pytest.raises(ValueError, match="at least one"):
        _ = settings.topics


def test_compose_backend_scale_invokes_expected_command(tmp_path: Path) -> None:
    backend = ComposeScaleBackend(tmp_path, "docker-compose.yml", "ugc-etl", 1.0)
    commands: list[list[str]] = []
    backend._run_command = lambda command: commands.append(command) or ""  # type: ignore[attr-defined]
    backend.scale(2, dry_run=False)
    assert commands == [
        [
            "docker",
            "compose",
            "-f",
            "docker-compose.yml",
            "up",
            "-d",
            "--no-deps",
            "--scale",
            "ugc-etl=2",
            "ugc-etl",
        ]
    ]


def test_compose_backend_replica_state_handles_transitioning(tmp_path: Path) -> None:
    backend = ComposeScaleBackend(tmp_path, "docker-compose.yml", "ugc-etl", 1.0)
    backend._run_command = lambda _command: '[{"State":"running"},{"State":"starting"}]'  # type: ignore[attr-defined]
    state = backend.replica_state()
    assert state.running_replicas == 1
    assert state.has_transitioning_replicas is True


def test_compose_backend_replica_state_accepts_json_lines(tmp_path: Path) -> None:
    backend = ComposeScaleBackend(tmp_path, "docker-compose.yml", "ugc-etl", 1.0)
    backend._run_command = lambda _command: (  # type: ignore[attr-defined]
        '{"State":"running"}\n{"State":"running"}'
    )
    state = backend.replica_state()
    assert state.running_replicas == 2
    assert state.has_transitioning_replicas is False


def test_compose_backend_replica_state_rejects_invalid_json(tmp_path: Path) -> None:
    backend = ComposeScaleBackend(tmp_path, "docker-compose.yml", "ugc-etl", 1.0)
    backend._run_command = lambda _command: "not-json"  # type: ignore[attr-defined]
    with pytest.raises(ValueError, match="unparsable"):
        backend.replica_state()


def test_compose_backend_wraps_subprocess_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    backend = ComposeScaleBackend(tmp_path, "docker-compose.yml", "ugc-etl", 1.0)

    def fail_run(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        raise subprocess.CalledProcessError(2, ["docker"], stderr="bad command")

    monkeypatch.setattr("app.clients.compose.subprocess.run", fail_run)
    with pytest.raises(ComposeCommandError, match="command failed"):
        backend.scale(2, dry_run=False)


class FakePartition:
    def __init__(
        self, topic: str, partition: int, offset: int | None, error: object = None
    ) -> None:
        self.topic = topic
        self.partition = partition
        self.offset = offset
        self.error = error


def test_kafka_client_observe_returns_lag_and_watermarks() -> None:
    client = object.__new__(ConfluentKafkaLagClient)
    client._bootstrap_servers = "kafka:9092"
    client._group_id = "ugc-etl"
    client._timeout_seconds = 1.0
    client._offset_invalid = -1001
    client._topic_partition_cls = lambda topic, partition: (topic, partition)
    client._topic_partitions = lambda: [("ugc-events", 0), ("ugc-events", 1)]  # type: ignore[method-assign]
    client._consumer_cls = lambda _config: type(
        "Consumer",
        (),
        {
            "committed": lambda self, _parts, timeout: [
                FakePartition("ugc-events", 0, 10),
                FakePartition("ugc-events", 1, 20),
            ],
            "get_watermark_offsets": (
                lambda self, part, timeout, cached: (0, 18) if part[1] == 0 else (0, 26)
            ),
            "close": lambda self: None,
        },
    )()
    observation = client.observe()
    assert observation.total_lag == 14
    assert observation.partition_count == 2
    assert observation.high_watermarks == {"ugc-events:0": 18, "ugc-events:1": 26}


def test_kafka_client_observe_uses_low_watermark_when_committed_offset_absent() -> None:
    client = object.__new__(ConfluentKafkaLagClient)
    client._bootstrap_servers = "kafka:9092"
    client._group_id = "ugc-etl"
    client._timeout_seconds = 1.0
    client._offset_invalid = -1001
    client._topic_partition_cls = lambda topic, partition: (topic, partition)
    client._topic_partitions = lambda: [  # type: ignore[method-assign]
        ("ugc-events", 0),
        ("ugc-events", 1),
        ("ugc-events", 2),
    ]
    client._consumer_cls = lambda _config: type(
        "Consumer",
        (),
        {
            "committed": lambda self, _parts, timeout: [
                FakePartition("ugc-events", 0, 10),
                FakePartition("ugc-events", 1, -1001),
                FakePartition("ugc-events", 2, None),
            ],
            "get_watermark_offsets": (
                lambda self, part, timeout, cached: (
                    (0, 20) if part[1] == 0 else (5, 11) if part[1] == 1 else (7, 7)
                )
            ),
            "close": lambda self: None,
        },
    )()
    observation = client.observe()
    assert observation.total_lag == 16
    assert observation.partition_count == 3
    assert observation.high_watermarks == {
        "ugc-events:0": 20,
        "ugc-events:1": 11,
        "ugc-events:2": 7,
    }


class FakeLagProvider:
    def __init__(self, observations: list[KafkaObservation]) -> None:
        self._observations = observations
        self.observe_calls = 0

    def observe(self) -> KafkaObservation:
        self.observe_calls += 1
        if not self._observations:
            raise RuntimeError("no observations left")
        return self._observations.pop(0)


class FakeScaleBackend:
    def __init__(self, running: int, transitioning: bool = False) -> None:
        self.state = ReplicaState(
            running_replicas=running, has_transitioning_replicas=transitioning
        )
        self.scaled_to: list[tuple[int, bool]] = []

    def replica_state(self) -> ReplicaState:
        return self.state

    def scale(self, workers: int, dry_run: bool) -> None:
        self.scaled_to.append((workers, dry_run))


def test_read_scaler_state_accepts_legacy_payload(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps({"last_scaled_at": 123.0}))
    state = read_scaler_state(state_file)
    assert state.last_scaled_at == 123.0
    assert state.observation_timestamp is None


def test_read_scaler_state_handles_corrupt_payload(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"
    state_file.write_text("{broken")
    state = read_scaler_state(state_file)
    assert state == ScalerState()


def test_run_scaler_skips_when_service_transitioning(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    lag_provider = FakeLagProvider([make_observation(0)])
    backend = FakeScaleBackend(running=1, transitioning=True)
    assert run_scaler(settings, lag_provider=lag_provider, scale_backend=backend) == 0
    assert backend.scaled_to == []


def test_run_scaler_restores_below_minimum_without_observation(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    lag_provider = FakeLagProvider([make_observation(0)])
    backend = FakeScaleBackend(running=0)
    assert run_scaler(settings, lag_provider=lag_provider, scale_backend=backend) == 0
    assert backend.scaled_to == [(1, False)]
    assert lag_provider.observe_calls == 0


def test_run_scaler_first_observation_writes_baseline_and_skips(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    lag_provider = FakeLagProvider(
        [make_observation(80_000, high_watermarks={"ugc-events:0": 1_000})]
    )
    backend = FakeScaleBackend(running=1)
    assert run_scaler(settings, lag_provider=lag_provider, scale_backend=backend) == 0
    assert backend.scaled_to == []
    state = read_scaler_state(settings.state_file)
    assert state.observation_timestamp is not None
    assert state.high_watermarks == {"ugc-events:0": 1_000}


def test_run_scaler_scales_up_directly_to_required_workers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = make_settings(tmp_path)
    write_scaler_state(
        settings.state_file,
        ScalerState(
            last_scaled_at=0.0,
            observation_timestamp=390.0,
            high_watermarks={"ugc-events:0": 0},
        ),
    )
    lag_provider = FakeLagProvider(
        [make_observation(0, high_watermarks={"ugc-events:0": 1_500_000})]
    )
    backend = FakeScaleBackend(running=1)
    monkeypatch.setattr("app.services.scaler.time.time", lambda: 400.0)
    assert run_scaler(settings, lag_provider=lag_provider, scale_backend=backend) == 0
    assert backend.scaled_to == [(4, False)]


def test_run_scaler_scales_down_one_worker_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = make_settings(tmp_path)
    write_scaler_state(
        settings.state_file,
        ScalerState(
            last_scaled_at=0.0,
            observation_timestamp=390.0,
            high_watermarks={"ugc-events:0": 1_000_000},
        ),
    )
    lag_provider = FakeLagProvider(
        [make_observation(0, high_watermarks={"ugc-events:0": 1_010_000})]
    )
    backend = FakeScaleBackend(running=4)
    monkeypatch.setattr("app.services.scaler.time.time", lambda: 400.0)
    assert run_scaler(settings, lag_provider=lag_provider, scale_backend=backend) == 0
    assert backend.scaled_to == [(3, False)]


def test_run_scaler_cooldown_suppresses_scale_and_refreshes_state(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = make_settings(tmp_path, cooldown_seconds=300)
    write_scaler_state(
        settings.state_file,
        ScalerState(
            last_scaled_at=900.0,
            observation_timestamp=990.0,
            high_watermarks={"ugc-events:0": 0},
        ),
    )
    lag_provider = FakeLagProvider(
        [make_observation(0, high_watermarks={"ugc-events:0": 1_500_000})]
    )
    backend = FakeScaleBackend(running=1)
    monkeypatch.setattr("app.services.scaler.time.time", lambda: 1_000.0)
    assert run_scaler(settings, lag_provider=lag_provider, scale_backend=backend) == 0
    assert backend.scaled_to == []
    updated_state = read_scaler_state(settings.state_file)
    assert updated_state.last_scaled_at == 900.0
    assert updated_state.observation_timestamp == 1_000.0


def test_run_scaler_dry_run_does_not_write_state(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = make_settings(tmp_path, dry_run=True)
    baseline_state = ScalerState(
        last_scaled_at=0.0,
        observation_timestamp=390.0,
        high_watermarks={"ugc-events:0": 0},
    )
    write_scaler_state(settings.state_file, baseline_state)
    baseline_payload = settings.state_file.read_text()
    lag_provider = FakeLagProvider(
        [make_observation(0, high_watermarks={"ugc-events:0": 1_500_000})]
    )
    backend = FakeScaleBackend(running=1)
    monkeypatch.setattr("app.services.scaler.time.time", lambda: 400.0)
    assert run_scaler(settings, lag_provider=lag_provider, scale_backend=backend) == 0
    assert backend.scaled_to == [(4, True)]
    assert settings.state_file.read_text() == baseline_payload


def test_run_scaler_raises_when_effective_partition_cap_below_minimum(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = make_settings(tmp_path, min_workers=3, max_workers=4)
    write_scaler_state(
        settings.state_file,
        ScalerState(
            last_scaled_at=0.0,
            observation_timestamp=10.0,
            high_watermarks={"ugc-events:0": 0},
        ),
    )
    lag_provider = FakeLagProvider(
        [make_observation(0, partition_count=2, high_watermarks={"ugc-events:0": 1_000_000})]
    )
    backend = FakeScaleBackend(running=3)
    monkeypatch.setattr("app.services.scaler.time.time", lambda: 20.0)
    with pytest.raises(ValueError, match="effective max workers is below minimum"):
        run_scaler(settings, lag_provider=lag_provider, scale_backend=backend)


def test_main_returns_error_for_invalid_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    get_settings.cache_clear()
    monkeypatch.setenv("PROJECT_DIR", str(tmp_path / "missing"))
    monkeypatch.setenv("COMPOSE_FILE", "docker-compose.yml")
    app_main = importlib.import_module("app.main")
    assert app_main.main() == 1
