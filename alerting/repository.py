from shared.db import SessionLocal
from shared.logging import get_logger
from shared.models import Alert

logger = get_logger("alerting.repository")


def persist_alert(
    alert_type: str,
    source_service: str,
    anomaly_type: str,
    severity: str,
    window_start,
    window_end,
    threshold: int,
    observed_count: int,
    fingerprint: str,
) -> int:
    session = SessionLocal()
    try:
        alert = Alert(
            alert_type=alert_type,
            source_service=source_service,
            anomaly_type=anomaly_type,
            severity=severity,
            window_start=window_start,
            window_end=window_end,
            threshold=threshold,
            observed_count=observed_count,
            status="triggered",
            fingerprint=fingerprint,
        )

        session.add(alert)
        session.commit()
        session.refresh(alert)

        logger.info(
            "Persisted alert id=%s source_service=%s anomaly_type=%s observed_count=%s",
            alert.id,
            alert.source_service,
            alert.anomaly_type,
            alert.observed_count,
        )
        return alert.id
    finally:
        session.close()