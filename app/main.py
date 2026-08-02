import logging
import subprocess
import sys

from pydantic import ValidationError

from app.core.config import get_settings
from app.services.scaler import run_scaler


LOGGER = logging.getLogger("ugc-etl-scaler")
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def main() -> int:
    try:
        settings = get_settings()
    except ValidationError as exc:
        logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
        LOGGER.error("Invalid scaler configuration: %s", exc)
        return 1

    logging.basicConfig(level=settings.log_level, format=LOG_FORMAT)
    try:
        return run_scaler(settings)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        LOGGER.error("Scaler made no change: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
