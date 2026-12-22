"""PostgreSQL sink. One batch = one transaction, so state and results never disagree."""
import hashlib
import time

import psycopg

from pipeline.validation import InvalidEvent, parse_event
from pipeline.windowing import process


def write_batch(conn: psycopg.Connection, messages: list, size: int, lateness: int) -> dict:
    """Validate, window and store a list of (topic, partition, offset, value_bytes, replay_line).

    Safe to call again with the same messages: already committed events are skipped.
    replay_line may be None. Returns the seconds spent parsing, windowing and in the database.
    """
    started = time.perf_counter()
    events, dead = [], []
    for topic, partition, offset, raw, line in messages:
        raw = raw or b""
        try:
            events.append(parse_event(raw))
        except InvalidEvent as error:
            # Same replay line = same message (rerun); identical bad payloads on different lines stay separate
            source = line if line is not None else f"{topic}:{partition}:{offset}".encode()
            digest = hashlib.sha256(source + b"|" + raw).hexdigest()
            dead.append((digest, topic, partition, offset, raw, str(error)))

    parsed = time.perf_counter()
    with conn.transaction(), conn.cursor() as cur:
        ids = [e.event_id for e in events]
        couriers = list({e.courier_id for e in events})

        # State lives in the database, so a restarted consumer continues exactly where it was
        cur.execute("""SELECT event_id::text FROM processed_events WHERE event_id = ANY(%s::uuid[])
                       UNION SELECT event_id::text FROM late_events WHERE event_id = ANY(%s::uuid[])""",
                    (ids, ids))
        seen = {row[0] for row in cur.fetchall()}
        cur.execute("SELECT courier_id, max_event_time FROM watermarks WHERE courier_id = ANY(%s)",
                    (couriers,))
        watermarks = dict(cur.fetchall())
        before = time.perf_counter()
        result = process(events, watermarks, seen, size, lateness)
        windowing = time.perf_counter() - before

        # Deliberately a plain INSERT: if two consumers race, one transaction fails and rolls back
        cur.executemany("INSERT INTO processed_events (event_id) VALUES (%s)",
                        [(e.event_id,) for e, _ in result.accepted])
        cur.executemany(
            """INSERT INTO late_events (event_id, courier_id, event_time, speed_kmh, window_start)
               VALUES (%s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING""",
            [(e.event_id, e.courier_id, e.event_time, e.speed_kmh, w) for e, w in result.late])
        cur.executemany(
            """INSERT INTO window_results (courier_id, window_start, event_count, speed_total)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (courier_id, window_start) DO UPDATE SET
                   event_count = window_results.event_count + EXCLUDED.event_count,
                   speed_total = window_results.speed_total + EXCLUDED.speed_total""",
            [(c, w, n, total) for (c, w), (n, total) in result.deltas.items()])
        cur.executemany(
            """INSERT INTO watermarks (courier_id, max_event_time) VALUES (%s, %s)
               ON CONFLICT (courier_id) DO UPDATE SET max_event_time = EXCLUDED.max_event_time""",
            list(result.max_seen.items()))
        cur.executemany(
            """INSERT INTO dead_letters (dead_letter_id, topic, partition_no, offset_no, payload, reason)
               VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (dead_letter_id) DO NOTHING""",
            dead)
    return {"parse": parsed - started, "window": windowing,
            "database": time.perf_counter() - parsed - windowing}
