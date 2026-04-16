from shared.schemas import AlertSignalEvent


def validate_alert_signal(payload: dict) -> AlertSignalEvent:
    return AlertSignalEvent.model_validate(payload)