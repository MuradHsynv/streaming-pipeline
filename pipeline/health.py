"""File-based heartbeat used by the Docker healthchecks of producer and consumer."""
from pathlib import Path

HEARTBEAT = Path("/tmp/heartbeat")


def beat() -> None:
    """Mark the process as alive by updating the heartbeat file."""
    HEARTBEAT.touch()
