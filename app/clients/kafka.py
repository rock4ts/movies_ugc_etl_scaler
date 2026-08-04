from __future__ import annotations

from typing import TYPE_CHECKING, Any

from app.core.protocols import KafkaObservation

if TYPE_CHECKING:
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient


class ConfluentKafkaLagClient:
    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: tuple[str, ...],
        timeout_seconds: float,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._topics = topics
        self._timeout_seconds = timeout_seconds
        self._offset_invalid, self._topic_partition_cls, self._consumer_cls, self._admin = (
            self._load_kafka_symbols()
        )

    def _load_kafka_symbols(
        self,
    ) -> tuple[int, type[TopicPartition], type[Consumer], AdminClient]:
        from confluent_kafka import OFFSET_INVALID, Consumer, TopicPartition
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": self._bootstrap_servers})
        return OFFSET_INVALID, TopicPartition, Consumer, admin

    def _topic_partitions(self) -> list[Any]:
        metadata = self._admin.list_topics(timeout=self._timeout_seconds)
        partitions: list[Any] = []
        for topic in self._topics:
            topic_metadata = metadata.topics.get(topic)
            if topic_metadata is None:
                raise ValueError(f"topic is missing from metadata: {topic}")
            if topic_metadata.error is not None:
                raise ValueError(f"topic metadata error for {topic}: {topic_metadata.error}")
            for partition_id in topic_metadata.partitions:
                partitions.append(self._topic_partition_cls(topic, partition_id))
        if not partitions:
            raise ValueError("no topic partitions resolved from metadata")
        return partitions

    def observe(self) -> KafkaObservation:
        partitions = self._topic_partitions()
        consumer = self._consumer_cls(
            {
                "bootstrap.servers": self._bootstrap_servers,
                "group.id": self._group_id,
                "enable.auto.commit": False,
                "allow.auto.create.topics": False,
            }
        )
        try:
            committed = consumer.committed(partitions, timeout=self._timeout_seconds)
            if not committed:
                raise ValueError(f"no partitions found for group {self._group_id!r}")
            if len(committed) != len(partitions):
                raise ValueError("result partitions does not match expected count")

            total_lag = 0
            high_watermarks: dict[str, int] = {}
            for partition in committed:
                if getattr(partition, "error", None) is not None:
                    raise ValueError(f"offset query error for {partition.topic}: {partition.error}")
                low, high = consumer.get_watermark_offsets(
                    self._topic_partition_cls(partition.topic, partition.partition),
                    timeout=self._timeout_seconds,
                    cached=False,
                )
                low_offset = int(low)
                high_offset = int(high)
                committed_offset = partition.offset
                if committed_offset in (None, self._offset_invalid):
                    effective_offset = low_offset
                else:
                    try:
                        normalized_offset = int(committed_offset)
                    except (TypeError, ValueError) as exc:
                        raise ValueError(
                            "unexpected committed offset type for "
                            f"{partition.topic}:{partition.partition}"
                        ) from exc
                    effective_offset = normalized_offset if normalized_offset >= 0 else low_offset
                total_lag += max(0, high_offset - effective_offset)
                watermark_key = f"{partition.topic}:{partition.partition}"
                high_watermarks[watermark_key] = high_offset
            return KafkaObservation(
                total_lag=total_lag,
                partition_count=len(partitions),
                high_watermarks=high_watermarks,
            )
        finally:
            consumer.close()
