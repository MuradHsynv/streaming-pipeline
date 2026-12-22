# Courier speed streaming pipeline

**Student:** Murad Huseynov, **student ID:** 2026200689

## Run
```bash
cp .env.example .env      # then set PGPASSWORD
docker compose up --build
# in a second terminal, after the consumer logs "processed ...":
docker compose run --rm consumer python -m pipeline.verify
```
Reset everything: `docker compose down -v` and delete `data/`.
Changing STUDENT_ID or SEED requires this reset.

## Event source
A seeded simulator (`pipeline/events.py`): 20 couriers, one reading every 5 s, 2 hours (28,800 events).
Replayed at 60x (2 minutes of wall time).

| Field | Meaning |
|---|---|
| event_id | UUID, unique |
| event_time | ISO-8601 with timezone |
| courier_id | entity, `courier-NNN`, also the message key |
| speed_kmh | numeric value that is aggregated |

Fault settings: 8% delayed within the allowance, 4% delayed by more than window + lateness, 2% malformed.
With seed 42 and these window settings: 12.0% of messages arrive out of order, 3.8% arrive after their
window has closed, and 2.1% are malformed. The stream is saved to `data/replay.jsonl` before replay.

## Tables (`migrations/001_init.sql`)
| Table | Primary key | Other columns |
|---|---|---|
| window_results | courier_id, window_start | event_count, speed_total, speed_avg |
| late_events | event_id | courier_id, event_time, speed_kmh, window_start |
| dead_letters | payload_hash | topic, partition_no, offset_no, payload, reason |
| processed_events | event_id | none |
| watermarks | courier_id | max_event_time |

## Validation rules
UTF-8 JSON object; all four fields present; event_id a UUID; event_time with timezone, years 2000-2100;
courier_id matches `courier-\d{3}`; speed_kmh a finite number (not boolean) from 0 to 150.
Byte-identical bad payloads are stored once, so that a replay does not duplicate rows.

## Window and lateness
2026200689 % 3 = 2, so the window is **120 s** and allowed lateness **60 s**.
Set by `STUDENT_ID % 3`: 0 -> 30 s / 10 s, 1 -> 60 s / 30 s, 2 -> 120 s / 60 s.

## Delivery
At-least-once from Kafka. The offset is committed after the database transaction, and redelivered
events are skipped, so each event affects the results once.

## Demonstrate crash safety
Start clean, add `CRASH_AFTER_DB_WRITE=1` to `.env`, run `docker compose up`. The consumer dies once
between the database commit and the offset commit, restarts, and `verify` still reports 0 mismatches.

## Measurements
Method: set `REPLAY_SPEED=0`, start clean, then:
```bash
docker compose up -d --wait kafka postgres
docker compose run --rm producer      # fill the topic first
docker compose up consumer            # read the "msg/s" log line
```
**Throughput:** 12,268 msg/s (28,800 messages in about 2.3 s, one consumer, one run, Docker on Windows).
Timed from the first batch to the last database write and offset commit.

**Limit:** one consumer process handles batches of up to 500 one after another: parsing and windowing
in Python, database queries and writes, a transaction commit, then an offset commit. Throughput is
bounded by the time of that sequence. The share of each step was not profiled. Running more
consumers (up to 6, one per partition) would be the first thing to try (not tested).

## Crash test result
The consumer exited abruptly once (os._exit) between the database write and the offset commit. It restarted, and
`pipeline.verify` reported 1,200 expected windows, 1,200 in the database, 0 mismatches.
