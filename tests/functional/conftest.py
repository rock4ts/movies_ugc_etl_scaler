import json
import os
import subprocess
import time
import uuid
from collections.abc import Generator
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from tests.functional.settings import test_settings


def _compose_command(*args: str) -> list[str]:
    return ["docker", "compose", "-f", str(test_settings.compose_file_path), *args]


def _compose_environment() -> dict[str, str]:
    return {**os.environ, "PWD": str(test_settings.project_dir)}


def _run_compose(
    *args: str,
    check: bool = True,
    timeout: float = test_settings.replica_timeout_seconds,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        _compose_command(*args),
        cwd=test_settings.project_dir,
        env=_compose_environment(),
        check=check,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _worker_replica_count() -> int:
    completed = _run_compose("ps", "--format", "json", test_settings.worker_service)
    output = completed.stdout.strip()
    if not output:
        return 0
    try:
        payload = json.loads(output)
        rows = payload if isinstance(payload, list) else [payload]
    except json.JSONDecodeError:
        rows = [json.loads(line) for line in output.splitlines()]
    return sum(str(row.get("State", "")).lower() == "running" for row in rows)


def _wait_for_worker_replicas(expected: int) -> None:
    deadline = time.monotonic() + test_settings.replica_timeout_seconds
    while time.monotonic() < deadline:
        if _worker_replica_count() == expected:
            return
        time.sleep(0.2)
    pytest.fail(
        f"worker replica count did not reach {expected}; "
        f"last observed count was {_worker_replica_count()}"
    )


def _set_worker_replicas(replicas: int) -> None:
    _run_compose(
        "up",
        "-d",
        "--no-deps",
        "--scale",
        f"{test_settings.worker_service}={replicas}",
        test_settings.worker_service,
    )
    _wait_for_worker_replicas(replicas)


def _wait_for_group_coordinator(topic: str, group_id: str) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": test_settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    partitions = [TopicPartition(topic, partition) for partition in range(3)]
    deadline = time.monotonic() + test_settings.kafka_timeout_seconds
    try:
        while True:
            try:
                consumer.committed(partitions, timeout=1)
                return
            except KafkaException:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.2)
    finally:
        consumer.close()


@dataclass(frozen=True)
class FunctionalScaler:
    topic: str
    group_id: str
    state_file: Path

    def produce(self, message_count: int) -> None:
        producer = Producer({"bootstrap.servers": test_settings.kafka_bootstrap_servers})
        for index in range(message_count):
            producer.produce(self.topic, value=f"event-{index}".encode())
        remaining = producer.flush(test_settings.kafka_timeout_seconds)
        assert remaining == 0, f"{remaining} Kafka messages were not delivered"

    def set_replicas(self, replicas: int) -> None:
        _set_worker_replicas(replicas)

    def replica_count(self) -> int:
        return _worker_replica_count()

    def run(self, *, target_drain_seconds: float = 1.0) -> subprocess.CompletedProcess[str]:
        return _run_compose(
            "exec",
            "-T",
            "-e",
            f"KAFKA_TOPICS={self.topic}",
            "-e",
            f"GROUP_ID={self.group_id}",
            "-e",
            f"STATE_FILE={self.state_file}",
            "-e",
            f"TARGET_DRAIN_SECONDS={target_drain_seconds}",
            "-e",
            f"PWD={test_settings.project_dir}",
            test_settings.compose_service,
            "python",
            "-m",
            "app.main",
            check=False,
        )

    def establish_baseline(self, *, target_drain_seconds: float = 1.0) -> None:
        _wait_for_group_coordinator(self.topic, self.group_id)
        completed = self.run(target_drain_seconds=target_drain_seconds)
        assert completed.returncode == 0, completed.stderr
        assert "No prior watermark baseline" in completed.stderr


def _delete_state(state_file: Path) -> None:
    lock_file = state_file.with_suffix(".lock")
    cleanup = (
        "from pathlib import Path; "
        f"Path({str(state_file)!r}).unlink(missing_ok=True); "
        f"Path({str(lock_file)!r}).unlink(missing_ok=True)"
    )
    _run_compose(
        "exec",
        "-T",
        test_settings.compose_service,
        "python",
        "-c",
        cleanup,
        check=False,
    )


@pytest.fixture
def functional_scaler() -> Generator[FunctionalScaler, None, None]:
    identifier = uuid.uuid4().hex
    topic = f"scaler-functional-{identifier}"
    group_id = f"scaler-functional-{identifier}"
    state_file = Path(f"/tmp/scaler-functional-{identifier}.json")
    admin = AdminClient({"bootstrap.servers": test_settings.kafka_bootstrap_servers})
    creation = admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic]
    creation.result(test_settings.kafka_timeout_seconds)

    scaler = FunctionalScaler(topic=topic, group_id=group_id, state_file=state_file)
    try:
        yield scaler
    finally:
        _set_worker_replicas(1)
        _delete_state(state_file)
        deletion = admin.delete_topics(
            [topic],
            operation_timeout=test_settings.kafka_timeout_seconds,
        )[topic]
        with suppress(Exception):
            deletion.result(test_settings.kafka_timeout_seconds)
