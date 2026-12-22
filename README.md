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

## Tables (`migrations/`)
| Table | Primary key | Other columns |
|---|---|---|
| window_results | courier_id, window_start | event_count, speed_total, speed_avg |
| late_events | event_id | courier_id, event_time, speed_kmh, window_start |
| dead_letters | dead_letter_id | topic, partition_no, offset_no, payload, reason |
| processed_events | event_id | none |
| watermarks | courier_id | max_event_time |

## Validation rules
UTF-8 JSON object; all four fields present; event_id a UUID; event_time with timezone, years 2000-2100 and not more than 5 minutes in the future;
courier_id matches `courier-\d{3}`; speed_kmh a finite number (not boolean) from 0 to 150.
Each bad message gets its own row, identified by a hash of its replay line number and payload,
so identical bad payloads are all kept and a producer rerun adds no duplicates.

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
**Hardware:** Intel Core i5-12450H, 32 GB RAM, Docker Desktop on Windows.

| Run | msg/s | parse (s) | window (s) | database (s) | offset commit (s) |
|---|---|---|---|---|---|
| 1 | 11,077 | 0.26 | 0.09 | 1.00 | 0.19 |
| 2 | 11,358 | 0.24 | 0.10 | 0.98 | 0.17 |
| 3 | 11,151 | 0.26 | 0.11 | 0.99 | 0.18 |

**Throughput (median of 3):** 11,151 msg/s for 28,800 messages and one consumer.
Timed from receiving the first batch to the last offset commit.

**Limit:** the database step is the largest, about two thirds of the timed work (median 0.99 s of 1.53 s).
It makes several statements and one transaction per batch of up to 500 messages, and batches run one
after another. The timed steps do not cover the whole run: about 1 s is probably the final `consume()`
waiting for its 1 s timeout on a partial batch (inferred, not timed), so the rate understates steady
throughput. Bulk inserts would be the first improvement to try, then more consumers (neither tested).

## Crash test result
The consumer exited abruptly once (os._exit) between the database write and the offset commit. It restarted, and
`pipeline.verify` reported 1,200 expected windows, 1,200 in the database, 0 mismatches.
