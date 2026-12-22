"""Kafka consumer: read a batch, commit to PostgreSQL, THEN commit the Kafka offset."""
import logging
import os
import signal
import time
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException

from pipeline.config import Settings
from pipeline.health import beat
from pipeline.sink import write_batch

log = logging.getLogger("consumer")


def main() -> None:
    """Run until the container is stopped."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    cfg = Settings()
    running = True

    def stop(*_):
        """Finish the current batch, then leave the loop."""
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    consumer = Consumer({"bootstrap.servers": cfg.bootstrap, "group.id": cfg.group_id,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "session.timeout.ms": 10000})  # notice a dead consumer quickly
    consumer.subscribe([cfg.topic])
    total, started, finished = 0, None, None
    crash_marker = Path(cfg.replay_file).with_name("crashed")  # used by the crash demo

    with psycopg.connect(cfg.dsn, autocommit=True) as conn:
        while running:
            beat()
            batch = consumer.consume(num_messages=500, timeout=1.0)
            messages = []
            for msg in batch:
                if msg.error():
                    if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        continue  # the producer has not created the topic yet
                    raise KafkaException(msg.error())
                messages.append((msg.topic(), msg.partition(), msg.offset(), msg.value()))

            if not messages:
                if started is not None:  # the stream went quiet: report the burst
                    seconds = max(finished - started, 1e-9)
                    log.info("processed %d messages in %.1fs = %.0f msg/s",
                             total, seconds, total / seconds)
                    total, started = 0, None
                continue

            started = started or time.monotonic()
            write_batch(conn, messages, cfg.window, cfg.lateness)  # 1. database commit
            if os.getenv("CRASH_AFTER_DB_WRITE") == "1" and total >= 2000 and not crash_marker.exists():
                crash_marker.touch()                               # crash only once
                os._exit(1)                                        # demo: die between 1 and 2
            consumer.commit(asynchronous=False)                    # 2. offset commit
            total += len(messages)
            finished = time.monotonic()
    consumer.close()


if __name__ == "__main__":
    main()
