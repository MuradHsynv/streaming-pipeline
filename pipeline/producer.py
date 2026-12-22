"""Save the stream to a file, then replay that file into Kafka."""
import json
import logging
import time
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from pipeline.config import Settings
from pipeline.events import build_stream
from pipeline.health import beat

log = logging.getLogger("producer")


def ensure_topic(cfg: Settings) -> None:
    """Create the topic with the chosen partition count if it does not exist."""
    admin = AdminClient({"bootstrap.servers": cfg.bootstrap})
    futures = admin.create_topics([NewTopic(cfg.topic, cfg.partitions, 1)])
    try:
        futures[cfg.topic].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def save_replay_file(cfg: Settings) -> Path:
    """Write the deterministic stream as one JSON object per line."""
    path = Path(cfg.replay_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for item in build_stream(cfg):
            handle.write(json.dumps(item) + "\n")
    return path


def replay(cfg: Settings, path: Path) -> None:
    """Send the file into Kafka, pacing by each message's arrival offset."""
    errors = []

    def delivered(error, _msg):
        """Collect delivery failures so they are not lost silently."""
        if error:
            errors.append(error)

    # Idempotence: retries cannot duplicate or reorder messages within a partition
    producer = Producer({"bootstrap.servers": cfg.bootstrap, "enable.idempotence": True})
    started, count = time.monotonic(), 0
    with path.open(encoding="utf-8") as handle:
        for number, line in enumerate(handle):
            item = json.loads(line)
            if cfg.speed > 0:
                wait = item["offset"] / cfg.speed - (time.monotonic() - started)
                if wait > 0:
                    time.sleep(wait)
            while True:
                try:
                    producer.produce(cfg.topic, key=item["key"], value=item["value"],
                                     on_delivery=delivered,
                                     # identifies this message across reruns (for dead letters)
                                     headers=[("replay-line", str(number).encode())])
                    break
                except BufferError:        # local queue full: let it drain
                    producer.poll(0.5)
            producer.poll(0)
            count += 1
            if count % 500 == 0:
                beat()
    remaining = producer.flush(60)
    if remaining or errors:
        raise RuntimeError(f"delivery failed: {remaining} unsent, {len(errors)} errors")
    log.info("sent %d messages", count)


def main() -> None:
    """Create the topic, write the replay file and publish it."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    cfg = Settings()
    beat()
    ensure_topic(cfg)
    replay(cfg, save_replay_file(cfg))


if __name__ == "__main__":
    main()
