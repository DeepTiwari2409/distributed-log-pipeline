from sqlalchemy import Column, Integer, String, Text, DateTime, UniqueConstraint
from sqlalchemy.sql import func

from shared.db import Base


class Anomaly(Base):
    __tablename__ = "anomalies"

    id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(128), nullable=False)
    source_service = Column(String(128), nullable=False)
    host_id = Column(String(128), nullable=False)
    anomaly_type = Column(String(128), nullable=False)
    severity = Column(String(32), nullable=False)
    reason = Column(Text, nullable=False)
    raw_payload = Column(Text, nullable=False)
    fingerprint = Column(String(256), nullable=False)
    event_timestamp = Column(DateTime(timezone=True), nullable=False)
    processed_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    __table_args__ = (
        UniqueConstraint("event_id", name="uq_anomalies_event_id"),
    )


class InvalidEvent(Base):
    __tablename__ = "invalid_events"

    id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(128), nullable=True)
    source_service = Column(String(128), nullable=True)
    failure_reason = Column(Text, nullable=False)
    payload = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())


class Alert(Base):
    __tablename__ = "alerts"

    id = Column(Integer, primary_key=True, autoincrement=True)
    alert_type = Column(String(128), nullable=False)
    source_service = Column(String(128), nullable=False)
    anomaly_type = Column(String(128), nullable=False)
    severity = Column(String(32), nullable=False)
    window_start = Column(DateTime(timezone=True), nullable=False)
    window_end = Column(DateTime(timezone=True), nullable=False)
    threshold = Column(Integer, nullable=False)
    observed_count = Column(Integer, nullable=False)
    status = Column(String(32), nullable=False, default="triggered")
    fingerprint = Column(String(256), nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())


class ArchiveBatch(Base):
    __tablename__ = "archive_batches"

    id = Column(Integer, primary_key=True, autoincrement=True)
    object_key = Column(String(512), nullable=False)
    record_count = Column(Integer, nullable=False)
    upload_status = Column(String(32), nullable=False)
    retry_count = Column(Integer, nullable=False, default=0)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    uploaded_at = Column(DateTime(timezone=True), nullable=True)