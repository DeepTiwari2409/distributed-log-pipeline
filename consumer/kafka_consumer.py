from shared.config import Config
from shared.kafka import build_kafka_consumer, build_kafka_producer
from shared.logging import get_logger

logger = get_logger("consumer.kafka")

consumer = build_kafka_consumer(
    topic=Config.KAFKA_RAW_TOPIC,
    group_id="log-pipeline-consumer-group",
)

producer = build_kafka_producer()


def publish_to_dlq(original_payload: dict, error_message: str) -> None:
    dlq_event = {
        "original_payload": original_payload,
        "error_message": error_message,
    }

    future = producer.send(
        topic=Config.KAFKA_DLQ_TOPIC,
        key=original_payload.get("source_service", "unknown-service"),
        value=dlq_event,
    )
    metadata = future.get(timeout=10)

    logger.warning(
        "Published event to DLQ topic=%s partition=%s offset=%s",
        metadata.topic,
        metadata.partition,
        metadata.offset,
    )


def publish_alert_signal(alert_payload: dict) -> None:
    future = producer.send(
        topic=Config.KAFKA_ALERT_TOPIC,
        key=alert_payload.get("source_service", "unknown-service"),
        value=alert_payload,
    )
    metadata = future.get(timeout=10)

    logger.info(
        "Published alert signal topic=%s partition=%s offset=%s anomaly_id=%s event_id=%s",
        metadata.topic,
        metadata.partition,
        metadata.offset,
        alert_payload.get("anomaly_id"),
        alert_payload.get("event_id"),
    )


def publish_archive_signal(archive_payload: dict) -> None:
    future = producer.send(
        topic=Config.ARCHIVE_TOPIC,
        key=archive_payload.get("source_service", "unknown-service"),
        value=archive_payload,
    )
    metadata = future.get(timeout=10)

    logger.info(
        "Published archive signal topic=%s partition=%s offset=%s event_id=%s",
        metadata.topic,
        metadata.partition,
        metadata.offset,
        archive_payload.get("event_id"),
    )