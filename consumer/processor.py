from datetime import datetime, timezone
from pydantic import ValidationError

from consumer.classifier import classify_event
from consumer.parser import parse_message
from consumer.repository import persist_anomaly, persist_invalid_event
from consumer.validator import validate_event
from consumer.kafka_consumer import publish_to_dlq, publish_alert_signal, publish_archive_signal
from shared.logging import get_logger

logger = get_logger("consumer.processor")


def process_message(payload: dict) -> None:
    parsed = parse_message(payload)

    try:
        event = validate_event(parsed)
    except ValidationError as exc:
        error_message = str(exc)
        invalid_event_id = persist_invalid_event(parsed, error_message)
        publish_to_dlq(parsed, error_message)

        logger.warning(
            "INVALID event persisted invalid_event_id=%s source_service=%s event_id=%s",
            invalid_event_id,
            parsed.get("source_service"),
            parsed.get("event_id"),
        )
        return

    archive_payload = {
        "event_id": event.event_id,
        "source_service": event.source_service,
        "host_id": event.host_id,
        "timestamp": event.timestamp.isoformat(),
        "log_level": event.log_level,
        "message": event.message,
        "trace_id": event.trace_id,
        "region": event.region,
        "environment": event.environment,
        "tags": event.tags,
        "archived_at": datetime.now(timezone.utc).isoformat(),
    }
    publish_archive_signal(archive_payload)

    result = classify_event(event)

    if result.is_anomaly:
        inserted, anomaly_id = persist_anomaly(event, result)

        if inserted:
            alert_payload = {
                "anomaly_id": anomaly_id,
                "event_id": event.event_id,
                "source_service": event.source_service,
                "host_id": event.host_id,
                "anomaly_type": result.anomaly_type,
                "severity": result.severity,
                "fingerprint": result.fingerprint,
                "event_timestamp": event.timestamp.isoformat(),
                "processed_at": datetime.now(timezone.utc).isoformat(),
            }

            publish_alert_signal(alert_payload)

            logger.info(
                "ANOMALY persisted anomaly_id=%s event_id=%s source_service=%s anomaly_type=%s severity=%s reason=%s fingerprint=%s",
                anomaly_id,
                event.event_id,
                event.source_service,
                result.anomaly_type,
                result.severity,
                result.reason,
                result.fingerprint,
            )
        else:
            logger.info(
                "ANOMALY duplicate ignored event_id=%s source_service=%s",
                event.event_id,
                event.source_service,
            )
    else:
        logger.info(
            "NORMAL event event_id=%s source_service=%s archived=true",
            event.event_id,
            event.source_service,
        )