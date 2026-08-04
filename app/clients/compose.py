from __future__ import annotations

import json
import logging
import subprocess
from pathlib import Path

from app.core.protocols import ReplicaState

LOGGER = logging.getLogger("ugc-etl-scaler")
_TRANSITION_KEYWORDS = ("starting", "created", "restarting", "removing")


class ComposeCommandError(RuntimeError):
    pass


class ComposeScaleBackend:
    def __init__(
        self,
        project_dir: Path,
        compose_file: str,
        service: str,
        command_timeout_seconds: float,
    ) -> None:
        self._project_dir = project_dir
        self._compose_file = compose_file
        self._service = service
        self._timeout_seconds = command_timeout_seconds

    def _compose_prefix(self) -> list[str]:
        return ["docker", "compose", "-f", self._compose_file]

    def _run_command(self, command: list[str]) -> str:
        try:
            completed = subprocess.run(
                command,
                cwd=self._project_dir,
                check=True,
                capture_output=True,
                text=True,
                timeout=self._timeout_seconds,
            )
            return completed.stdout
        except subprocess.TimeoutExpired as exc:
            raise ComposeCommandError(
                f"command timed out after {self._timeout_seconds}s: {' '.join(command)}"
            ) from exc
        except subprocess.CalledProcessError as exc:
            stderr = (exc.stderr or "").strip()
            if len(stderr) > 800:
                stderr = f"{stderr[:800]}..."
            raise ComposeCommandError(
                f"command failed (exit={exc.returncode}): {' '.join(command)}; stderr={stderr}"
            ) from exc

    def _parse_ps_json(self, output: str) -> list[dict[str, object]]:
        payload = output.strip()
        if not payload:
            return []
        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError as exc:
            raise ValueError("docker compose ps returned unparsable json") from exc
        if isinstance(parsed, list):
            return [row for row in parsed if isinstance(row, dict)]
        if isinstance(parsed, dict):
            return [parsed]
        raise ValueError("docker compose ps returned an unexpected payload")

    def replica_state(self) -> ReplicaState:
        output = self._run_command(
            [*self._compose_prefix(), "ps", "--format", "json", self._service]
        )
        rows = self._parse_ps_json(output)
        running = 0
        transitioning = False
        for row in rows:
            state_text = str(row.get("State")).lower()
            if not state_text:
                continue
            if state_text == "running":
                running += 1
                continue
            if any(keyword == state_text for keyword in _TRANSITION_KEYWORDS):
                transitioning = True
        return ReplicaState(running_replicas=running, has_transitioning_replicas=transitioning)

    def scale(self, workers: int, dry_run: bool) -> None:
        command = [
            *self._compose_prefix(),
            "up",
            "-d",
            "--no-deps",
            "--scale",
            f"{self._service}={workers}",
            self._service,
        ]
        if dry_run:
            LOGGER.info("Dry run: %s", " ".join(command))
            return
        self._run_command(command)
