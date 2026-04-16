from datetime import datetime
from typing import List, Literal
from pydantic import BaseModel, Field


class RawLogEvent(BaseModel):
    event_id: str = Field(..., min_length=1)
    source_service: str = Field(..., min_length=1)
    host_id: str = Field(..., min_length=1)
    timestamp: datetime
    log_level: Literal["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]
    message: str = Field(..., min_length=1)
    trace_id: str = Field(..., min_length=1)
    region: str = Field(..., min_length=1)
    environment: Literal["dev", "staging", "prod"]
    tags: List[str]


class AlertSignalEvent(BaseModel):
    anomaly_id: int
    event_id: str = Field(..., min_length=1)
    source_service: str = Field(..., min_length=1)
    host_id: str = Field(..., min_length=1)
    anomaly_type: str = Field(..., min_length=1)
    severity: Literal["low", "medium", "high"]
    fingerprint: str = Field(..., min_length=1)
    event_timestamp: datetime
    processed_at: datetime


class ArchiveSignalEvent(BaseModel):
    event_id: str = Field(..., min_length=1)
    source_service: str = Field(..., min_length=1)
    host_id: str = Field(..., min_length=1)
    timestamp: datetime
    log_level: Literal["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]
    message: str = Field(..., min_length=1)
    trace_id: str = Field(..., min_length=1)
    region: str = Field(..., min_length=1)
    environment: Literal["dev", "staging", "prod"]
    tags: List[str]
    archived_at: datetime