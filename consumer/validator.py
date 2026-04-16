from pydantic import ValidationError
from shared.schemas import RawLogEvent


def validate_event(payload: dict) -> RawLogEvent:
    return RawLogEvent.model_validate(payload)