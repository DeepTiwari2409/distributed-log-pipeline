import json
from sqlalchemy.exc import IntegrityError

from shared.db import SessionLocal
from shared.logging import get_logger
from shared.models import Anomaly, InvalidEvent
from shared.schemas import RawLogEvent
from consumer.classifier import ClassificationResult

logger = get_logger("consumer.repository")


def persist_anomaly(event: RawLogEvent, classification: ClassificationResult) -> tuple[bool, int | None]:
    session = SessionLocal()
    try:
        anomaly = Anomaly(
            event_id=event.event_id,
            source_service=event.source_service,
            host_id=event.host_id,
            anomaly_type=classification.anomaly_type or "unknown",
            severity=classification.severity,
            reason=classification.reason,
            raw_payload=json.dumps(event.model_dump(mode="json")),
            fingerprint=classification.fingerprint,
            event_timestamp=event.timestamp,
        )

        session.add(anomaly)
        session.commit()
        session.refresh(anomaly)

        logger.info(
            "Persisted anomaly id=%s event_id=%s source_service=%s",
            anomaly.id,
            anomaly.event_id,
            anomaly.source_service,
        )
        return True, anomaly.id

    except IntegrityError:
        session.rollback()
        logger.info(
            "Duplicate anomaly suppressed for event_id=%s",
            event.event_id,
        )
        return False, None

    finally:
        session.close()


def persist_invalid_event(payload: dict, failure_reason: str) -> int:
    session = SessionLocal()
    try:
        invalid_event = InvalidEvent(
            event_id=payload.get("event_id"),
            source_service=payload.get("source_service"),
            failure_reason=failure_reason,
            payload=json.dumps(payload),
        )

        session.add(invalid_event)
        session.commit()
        session.refresh(invalid_event)

        logger.info(
            "Persisted invalid event id=%s source_service=%s event_id=%s",
            invalid_event.id,
            invalid_event.source_service,
            invalid_event.event_id,
        )
        return invalid_event.id

    finally:
        session.close()