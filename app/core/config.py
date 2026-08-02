from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, NonNegativeInt, PositiveFloat, PositiveInt, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        case_sensitive=False,
        extra="ignore",
        populate_by_name=True,
        frozen=True,
    )

    project_dir: Path = Field(default=Path("/workspace"), alias="PROJECT_DIR")
    compose_file: str = Field(default="docker-compose.yml", alias="COMPOSE_FILE")
    service: str = Field(default="ugc-etl", alias="SERVICE")
    kafka_bootstrap_servers: str = Field(
        default="kafka-1:9092,kafka-2:9092,kafka-3:9092",
        alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    kafka_topics: str = Field(
        default="ugc-events,ugc-anonymous-events",
        alias="KAFKA_TOPICS",
    )
    group_id: str = Field(default="ugc-etl", alias="GROUP_ID")

    min_workers: PositiveInt = Field(default=1, alias="MIN_WORKERS")
    max_workers: PositiveInt = Field(default=4, alias="MAX_WORKERS")
    single_worker_throughput: PositiveInt = Field(default=150_000, alias="SINGLE_WORKER_THROUGHPUT")
    additional_worker_throughput: PositiveInt = Field(
        default=15_000,
        alias="ADDITIONAL_WORKER_THROUGHPUT",
    )
    target_drain_seconds: PositiveFloat = Field(default=600.0, alias="TARGET_DRAIN_SECONDS")
    target_utilization: PositiveFloat = Field(default=0.8, alias="TARGET_UTILIZATION")
    scale_down_utilization: PositiveFloat = Field(default=0.6, alias="SCALE_DOWN_UTILIZATION")
    cooldown_seconds: NonNegativeInt = Field(default=300, alias="COOLDOWN_SECONDS")

    command_timeout_seconds: PositiveFloat = Field(default=60.0, alias="COMMAND_TIMEOUT_SECONDS")
    kafka_timeout_seconds: PositiveFloat = Field(default=30.0, alias="KAFKA_TIMEOUT_SECONDS")
    state_file: Path = Field(
        default=Path("/var/lib/ugc-etl-scaler/state.json"),
        alias="STATE_FILE",
    )
    dry_run: bool = Field(default=False, alias="DRY_RUN")
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        alias="LOG_LEVEL",
    )

    @field_validator("service", "group_id", "kafka_bootstrap_servers", "compose_file")
    @classmethod
    def validate_non_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("must be non-empty")
        return cleaned

    @model_validator(mode="after")
    def validate_thresholds_and_paths(self) -> "Settings":
        if self.max_workers < self.min_workers:
            raise ValueError("MAX_WORKERS must be greater than or equal to MIN_WORKERS")
        if not 0 < self.target_utilization < 1:
            raise ValueError("TARGET_UTILIZATION must satisfy 0 < value < 1")
        if not 0 < self.scale_down_utilization < 1:
            raise ValueError("SCALE_DOWN_UTILIZATION must satisfy 0 < value < 1")
        if self.scale_down_utilization >= self.target_utilization:
            raise ValueError(
                "SCALE_DOWN_UTILIZATION must be less than TARGET_UTILIZATION"
            )
        if not self.project_dir.exists():
            raise ValueError(f"PROJECT_DIR does not exist: {self.project_dir}")
        if not self.project_dir.is_dir():
            raise ValueError(f"PROJECT_DIR is not a directory: {self.project_dir}")
        if not self.compose_file_path.exists():
            raise ValueError(f"compose file does not exist: {self.compose_file_path}")
        if not self.compose_file_path.is_file():
            raise ValueError(f"compose path is not a file: {self.compose_file_path}")
        return self

    @property
    def topics(self) -> tuple[str, ...]:
        topics = tuple(topic.strip() for topic in self.kafka_topics.split(",") if topic.strip())
        if not topics:
            raise ValueError("KAFKA_TOPICS must contain at least one topic")
        return topics

    @property
    def compose_file_path(self) -> Path:
        compose_path = Path(self.compose_file)
        if compose_path.is_absolute():
            return compose_path
        return self.project_dir / compose_path


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
