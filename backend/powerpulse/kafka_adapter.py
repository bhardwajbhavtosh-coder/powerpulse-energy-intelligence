"""Optional Kafka/Redpanda producer and consumer adapter.

Install the optional dependency with ``python -m pip install -e .[kafka]``.
The local dashboard and SQLite pipeline remain usable without Kafka.
"""
from __future__ import annotations

import json
from typing import Any

from .pipeline import EnergyPipeline


def _client_types():
    try:
        from confluent_kafka import Consumer, Producer
    except ImportError as exc:
        raise SystemExit("Kafka support requires the optional extra: python -m pip install -e .[kafka]") from exc
    return Consumer, Producer


def publish_events(events: list[dict[str, Any]], brokers: str, topic: str) -> int:
    _, Producer = _client_types()
    producer = Producer({"bootstrap.servers": brokers, "client.id": "powerpulse-simulator", "enable.idempotence": True})
    delivered = 0
    errors: list[str] = []

    def on_delivery(error, message):
        nonlocal delivered
        if error:
            errors.append(str(error))
        else:
            delivered += 1

    for event in events:
        key = f"{event['site_id']}|{event['meter_id']}"
        producer.produce(topic, key=key.encode(), value=json.dumps(event, separators=(",", ":")).encode(), on_delivery=on_delivery, headers=[("schema_version", event["schema_version"])])
        producer.poll(0)
    producer.flush(30)
    if errors:
        raise RuntimeError("Kafka delivery failed: " + "; ".join(errors[:3]))
    return delivered


def consume_events(pipeline: EnergyPipeline, brokers: str, topic: str, group_id: str, from_beginning: bool = False) -> None:
    Consumer, _ = _client_types()
    consumer = Consumer({"bootstrap.servers": brokers, "group.id": group_id, "enable.auto.commit": False, "auto.offset.reset": "earliest" if from_beginning else "latest", "isolation.level": "read_committed"})
    consumer.subscribe([topic])
    print(f"Consuming {topic} from {brokers} as {group_id}; Ctrl+C to stop.")
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                print(f"Kafka consumer error: {message.error()}")
                continue
            try:
                payload = json.loads(message.value())
                if not isinstance(payload, dict):
                    raise ValueError("Kafka event must be a JSON object")
                payload.setdefault("source_partition", message.partition())
                payload.setdefault("source_offset", message.offset())
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
                payload = {"_invalid_kafka_payload": message.value().decode("utf-8", errors="replace"), "_decode_error": str(exc), "_topic": message.topic(), "_partition": message.partition(), "_offset": message.offset()}
            result = pipeline.ingest(payload, source=f"kafka:{message.topic()}")
            print(json.dumps({"partition": message.partition(), "offset": message.offset(), **result}, separators=(",", ":")))
            # Commit only after the silver write or durable dead-letter write returns.
            consumer.commit(message=message, asynchronous=False)
    except KeyboardInterrupt:
        print("\nStopping Kafka consumer.")
    finally:
        consumer.close()
