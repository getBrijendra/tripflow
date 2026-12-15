"""Kafka helpers shared by the replayer (producer) and the stream job (topic setup)."""

from __future__ import annotations

from tripflow.config import EnvConfig
from tripflow.spark import get_logger

log = get_logger("tripflow.kafka")


def topic_for(dataset: str, source: str) -> str:
    return f"tripflow.{dataset}.{source}"


def client_config(env: EnvConfig) -> dict[str, str]:
    if not env.kafka_bootstrap:
        raise SystemExit(f"no Kafka configured for env {env.env!r}: set kafka.bootstrap_servers")
    return {"bootstrap.servers": env.kafka_bootstrap, **env.kafka_options}


def ensure_topics(env: EnvConfig, topics: list[str], partitions: int = 3) -> None:
    """Create missing topics, so a stream can start before the first event is produced."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(client_config(env))
    existing = set(admin.list_topics(timeout=15).topics)
    missing = [t for t in topics if t not in existing]
    if not missing:
        return
    futures = admin.create_topics([NewTopic(t, num_partitions=partitions, replication_factor=1) for t in missing])
    for topic, future in futures.items():
        try:
            future.result()
            log.info("created topic %s", topic)
        except Exception as err:  # another client may have created it meanwhile
            if "TOPIC_ALREADY_EXISTS" not in str(err):
                raise


class Producer:
    """Thin wrapper over confluent_kafka.Producer that surfaces delivery errors."""

    def __init__(self, env: EnvConfig):
        from confluent_kafka import Producer as _Producer

        self._producer = _Producer({**client_config(env), "linger.ms": 20, "compression.type": "lz4"})
        self.errors = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.errors += 1
            if self.errors <= 5:
                log.error("delivery failed: %s", err)

    def send(self, topic: str, key: str, value: bytes) -> None:
        while True:
            try:
                self._producer.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue full: let the client drain it
                self._producer.poll(0.5)
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(30)
