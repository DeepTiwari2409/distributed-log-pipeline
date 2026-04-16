import hashlib
from dataclasses import dataclass

from shared.schemas import RawLogEvent


@dataclass
class ClassificationResult:
    is_anomaly: bool
    anomaly_type: str | None
    severity: str
    reason: str
    fingerprint: str


ANOMALY_KEYWORDS = {
    "failed": "operation_failure",
    "timeout": "timeout_issue",
    "unauthorized": "unauthorized_access",
    "denied": "access_denied",
    "corruption": "data_corruption",
    "disk full": "capacity_issue",
    "connection failure": "dependency_failure",
}


def build_fingerprint(event: RawLogEvent, anomaly_type: str | None) -> str:
    base = f"{event.source_service}|{event.host_id}|{anomaly_type or 'normal'}|{event.message.lower()}"
    return hashlib.sha256(base.encode("utf-8")).hexdigest()


def classify_event(event: RawLogEvent) -> ClassificationResult:
    message_lower = event.message.lower()

    matched_type = None
    reason_parts = []

    for keyword, anomaly_type in ANOMALY_KEYWORDS.items():
        if keyword in message_lower:
            matched_type = anomaly_type
            reason_parts.append(f"keyword={keyword}")
            break

    level_based_anomaly = event.log_level in {"ERROR", "CRITICAL"}
    if level_based_anomaly:
        reason_parts.append(f"log_level={event.log_level}")

    is_anomaly = matched_type is not None or level_based_anomaly

    if not is_anomaly:
        return ClassificationResult(
            is_anomaly=False,
            anomaly_type=None,
            severity="low",
            reason="normal event",
            fingerprint=build_fingerprint(event, None),
        )

    severity = "medium"
    if event.log_level == "CRITICAL" or matched_type in {
        "data_corruption",
        "unauthorized_access",
        "capacity_issue",
    }:
        severity = "high"

    if event.log_level == "ERROR" and severity != "high":
        severity = "medium"

    return ClassificationResult(
        is_anomaly=True,
        anomaly_type=matched_type or "generic_error",
        severity=severity,
        reason=", ".join(reason_parts) if reason_parts else "rule-based anomaly",
        fingerprint=build_fingerprint(event, matched_type or "generic_error"),
    )