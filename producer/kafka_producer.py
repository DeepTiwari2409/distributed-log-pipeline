from shared.config import Config
from shared.kafka import build_kafka_producer
from shared.logging import get_logger

logger = get_logger("producer.kafka")

producer = None


def get_producer():
    global producer
    if producer is None:
        producer = build_kafka_producer()
    return producer


def publish_raw_event(event: dict) -> None:
    source_service = event.get("source_service", "unknown-service")
    future = get_producer().send(
        topic=Config.KAFKA_RAW_TOPIC,
        key=source_service,
        value=event,
    )
    metadata = future.get(timeout=10)
    logger.info(
        "Published event to Kafka topic=%s partition=%s offset=%s event_id=%s",
        metadata.topic,
        metadata.partition,
        metadata.offset,
        event.get("event_id"),
    )
