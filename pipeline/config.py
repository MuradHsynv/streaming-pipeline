"""All settings, read from environment variables in one place."""
import os
from dataclasses import dataclass, field

# student_id % 3 -> (window seconds, allowed lateness seconds), from the assignment table
PARAMETERS = {0: (30, 10), 1: (60, 30), 2: (120, 60)}


def window_parameters(student_id: int) -> tuple[int, int]:
    """Return (window_seconds, lateness_seconds) for a student ID."""
    return PARAMETERS[student_id % 3]


def _env(name: str, default: str, cast=str):
    """Build a dataclass field that reads one environment variable when Settings is created."""
    return field(default_factory=lambda: cast(os.getenv(name, default)))


@dataclass(frozen=True)
class Settings:
    """Runtime configuration shared by producer, consumer and verifier."""
    student_id: int = _env("STUDENT_ID", "0", int)
    bootstrap: str = _env("KAFKA_BOOTSTRAP", "kafka:9092")
    topic: str = _env("TOPIC", "courier-speed")
    partitions: int = _env("PARTITIONS", "6", int)
    group_id: str = _env("GROUP_ID", "window-aggregator")
    replay_file: str = _env("REPLAY_FILE", "data/replay.jsonl")
    seed: int = _env("SEED", "42", int)
    # Event-time seconds per wall-clock second (60 = 1 hour per minute, 0 = as fast as possible)
    speed: float = _env("REPLAY_SPEED", "60", float)
    duration: int = _env("DURATION_SECONDS", "7200", int)
    couriers: int = _env("COURIERS", "20", int)
    interval: int = _env("EVENT_INTERVAL_SECONDS", "5", int)
    out_of_order_share: float = _env("OUT_OF_ORDER_SHARE", "0.08", float)
    too_late_share: float = _env("TOO_LATE_SHARE", "0.04", float)
    malformed_share: float = _env("MALFORMED_SHARE", "0.02", float)

    @property
    def window(self) -> int:
        """Tumbling window size in seconds."""
        return window_parameters(self.student_id)[0]

    @property
    def lateness(self) -> int:
        """Allowed lateness in seconds."""
        return window_parameters(self.student_id)[1]

    @property
    def dsn(self) -> str:
        """PostgreSQL connection string; the password only ever comes from the environment."""
        return (f"host={os.getenv('PGHOST', 'postgres')} port={os.getenv('PGPORT', '5432')} "
                f"dbname={os.getenv('PGDATABASE', 'pipeline')} user={os.getenv('PGUSER', 'pipeline')} "
                f"password={os.environ['PGPASSWORD']}")
