from pathlib import Path

from pydantic import PositiveFloat
from pydantic_settings import BaseSettings, SettingsConfigDict

_PROJECT_DIR = Path(__file__).resolve().parents[2]


class FunctionalTestSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="SCALER_TEST_",
        case_sensitive=False,
        extra="ignore",
        frozen=True,
    )

    project_dir: Path = _PROJECT_DIR
    compose_file: Path = Path("docker-compose.tests.yaml")
    compose_service: str = "ugc-etl-scaler"
    worker_service: str = "test-worker"

    kafka_bootstrap_servers: str = "localhost:9094"
    kafka_timeout_seconds: PositiveFloat = 10
    replica_timeout_seconds: PositiveFloat = 20

    @property
    def compose_file_path(self) -> Path:
        if self.compose_file.is_absolute():
            return self.compose_file
        return self.project_dir / self.compose_file


test_settings = FunctionalTestSettings()
