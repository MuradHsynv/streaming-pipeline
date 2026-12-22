# Design

## 1. Partition count and key
6 partitions (`pipeline/config.py:25`), key = courier_id (`pipeline/producer.py:59`).
All events of a courier go to one partition, so Kafka keeps them in the order they were sent; the idempotent
producer (`pipeline/producer.py:48`) keeps that true across retries. There is no ordering between
couriers, and none is needed because the watermark is per courier. 6 allows up to 6 consumers and divides
evenly by 1, 2 and 3; with only 20 keys the load is uneven. With the
default CRC32 partitioner, partitions 0-5 get 6, 2, 1, 4, 3 and 4 couriers. Partition 0 carries 30% of
the traffic, so adding consumers can speed things up by at most about 3.3x, not 6x.
"Order" means arrival order: the injected delays deliberately make it differ from event-time order.

## 2. Consumer killed after the database write, before the offset commit
Kafka redelivers the batch. The events are already in processed_events or late_events, loaded at
`pipeline/sink.py:35` and skipped at `pipeline/windowing.py:41`.
Results, watermarks and event IDs were written in one transaction (`pipeline/sink.py:30`),
and the offset is committed only afterwards (`pipeline/consumer.py:87`).
The window upsert adds to the existing row, so it is safe only because of that deduplication.

## 3. When is a window closed?
When (newest event time of the courier - lateness) >= window end (`pipeline/windowing.py:47`).
A later event for that window goes to late_events and does not change window_results.
Trade-off: a courier that stops sending never advances its watermark. Its results are still stored,
because every batch upserts them, but its last windows are never formally closed.

## 4. Delivery guarantee
At-least-once delivery with an idempotent sink, giving effectively-once results. It is not Kafka
exactly-once. To strengthen it: 3 brokers with replication factor 3 and min.insync.replicas=2 (the idempotent
producer already uses acks=all, but with one broker, losing its data loses the topic); store offsets
in PostgreSQL in the same transaction; prune processed_events by age, together with a rule rejecting
events older than the pruned range.
