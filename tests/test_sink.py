"""Sink tests against a real PostgreSQL. Skipped when PGPASSWORD is not set."""
import json
import os
import uuid
from pathlib import Path

import pytest

from pipeline.config import Settings
from pipeline.sink import write_batch

pytestmark = pytest.mark.skipif("PGPASSWORD" not in os.environ, reason="needs PostgreSQL")
TABLES = ("window_results", "late_events", "dead_letters", "processed_events", "watermarks")


@pytest.fixture
def conn():
    """A connection to a private, freshly migrated schema that is dropped afterwards."""
    import psycopg
    schema = f"test_{uuid.uuid4().hex}"
    with psycopg.connect(Settings().dsn, autocommit=True) as connection:
        connection.execute(f"CREATE SCHEMA {schema}")
        connection.execute(f"SET search_path TO {schema}")
        for migration in sorted(Path("migrations").glob("*.sql")):
            connection.execute(migration.read_text())
        yield connection
        connection.execute(f"DROP SCHEMA {schema} CASCADE")


def message(offset, seconds, line):
    """A valid message `seconds` after 2026-01-01."""
    value = json.dumps({"event_id": str(uuid.uuid4()), "courier_id": "courier-001", "speed_kmh": 10,
                        "event_time": f"2026-01-01T00:{seconds // 60:02d}:{seconds % 60:02d}+00:00"})
    return ("t", 0, offset, value.encode(), line)


def snapshot(connection):
    """Every row of every table, in a stable order."""
    return {t: connection.execute(f"SELECT * FROM {t} ORDER BY 1, 2").fetchall()
            if t in ("window_results", "dead_letters")
            else connection.execute(f"SELECT * FROM {t} ORDER BY 1").fetchall() for t in TABLES}


def test_processing_twice_changes_nothing(conn):
    batch = [message(0, 1, b"0"), message(1, 600, b"1"), message(2, 2, b"2"),
             ("t", 0, 3, b"{oops", b"3")]
    write_batch(conn, batch, 120, 60)
    first = snapshot(conn)
    write_batch(conn, batch, 120, 60)
    assert snapshot(conn) == first
    assert len(first["late_events"]) == 1


def test_identical_bad_payloads_each_get_a_row(conn):
    batch = [("t", 0, 0, b"{oops", b"0"), ("t", 0, 1, b"{oops", b"1"), ("t", 0, 2, None, None)]
    write_batch(conn, batch, 120, 60)
    write_batch(conn, batch, 120, 60)
    assert conn.execute("SELECT count(*) FROM dead_letters").fetchone()[0] == 3
