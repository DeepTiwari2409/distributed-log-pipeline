from flask import Blueprint, jsonify
from sqlalchemy import select

from shared.db import SessionLocal
from shared.models import Anomaly

anomalies_bp = Blueprint("anomalies", __name__)


@anomalies_bp.get("/anomalies")
def list_anomalies():
    session = SessionLocal()
    try:
        rows = session.execute(
            select(Anomaly).order_by(Anomaly.id.desc()).limit(50)
        ).scalars().all()

        result = []
        for row in rows:
            result.append(
                {
                    "id": row.id,
                    "event_id": row.event_id,
                    "source_service": row.source_service,
                    "host_id": row.host_id,
                    "anomaly_type": row.anomaly_type,
                    "severity": row.severity,
                    "reason": row.reason,
                    "fingerprint": row.fingerprint,
                    "event_timestamp": row.event_timestamp.isoformat(),
                    "processed_at": row.processed_at.isoformat(),
                }
            )

        return jsonify(result), 200
    finally:
        session.close()