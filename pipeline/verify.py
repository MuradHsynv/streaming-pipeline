"""Recompute the expected result from the replay file with Pandas and compare with PostgreSQL.

Intentionally imports nothing from validation.py or windowing.py, so a bug there cannot hide here.
"""
import json
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd
import psycopg

from pipeline.config import Settings


def _is_valid(data) -> bool:
    """Independent re-statement of the validation rules for the simulator's data."""
    try:
        speed = data["speed_kmh"]
        stamp = pd.Timestamp(data["event_time"])
        return (type(speed) in (int, float) and 0 <= speed <= 150 and stamp.tzinfo is not None
                and stamp <= datetime.now(timezone.utc) + timedelta(minutes=5)
                and bool(data["event_id"]) and bool(data["courier_id"]))
    except (KeyError, TypeError, ValueError):
        return False


def expected_windows(path: str, window: int, lateness: int) -> pd.DataFrame:
    """Return columns courier_id, window_start (epoch seconds), event_count, speed_total."""
    rows = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            try:
                data = json.loads(json.loads(line)["value"])
            except ValueError:
                continue
            if _is_valid(data):
                rows.append(data)
    df = pd.DataFrame(rows).drop_duplicates("event_id")
    when = pd.to_datetime(df["event_time"], utc=True)
    df["t"] = when.dt.as_unit("s").astype("int64")  # whole seconds since the Unix epoch
    df["window_start"] = df["t"] // window * window
    # newest event time of the same courier among the rows that arrived BEFORE this one
    newest = df.groupby("courier_id")["t"].transform(lambda s: s.cummax().shift())
    late = (newest - lateness) >= (df["window_start"] + window)
    on_time = df[~late]
    return (on_time.groupby(["courier_id", "window_start"])["speed_kmh"]
            .agg(event_count="count", speed_total="sum").reset_index())


def main() -> int:
    """Exit code 0 if the database matches the replay file, otherwise 1."""
    cfg = Settings()
    expected = expected_windows(cfg.replay_file, cfg.window, cfg.lateness)
    with psycopg.connect(cfg.dsn) as conn:
        rows = conn.execute("""SELECT courier_id, extract(epoch FROM window_start)::bigint,
                                      event_count, speed_total::float8 FROM window_results""").fetchall()
    actual = pd.DataFrame(rows, columns=list(expected.columns))
    merged = expected.merge(actual, on=["courier_id", "window_start"], how="outer",
                            suffixes=("_expected", "_actual"), indicator=True)
    bad = merged[(merged["_merge"] != "both")
                 | (merged["event_count_expected"] != merged["event_count_actual"])
                 | ((merged["speed_total_expected"] - merged["speed_total_actual"]).abs() > 1e-6)]
    print(f"expected windows: {len(expected)}, database windows: {len(actual)}, mismatches: {len(bad)}")
    if len(bad):
        print(bad.head(20).to_string(index=False))
    return 1 if len(bad) else 0


if __name__ == "__main__":
    sys.exit(main())
