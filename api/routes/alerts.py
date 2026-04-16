from flask import Blueprint, jsonify
from sqlalchemy import select

from shared.db import SessionLocal
from shared.models import Alert

alerts_bp = Blueprint("alerts", __name__)


@alerts_bp.get("/alerts")
def list_alerts():
    session = SessionLocal()
    try:
        rows = session.execute(
            select(Alert).order_by(Alert.id.desc()).limit(50)
        ).scalars().all()

        result = []
        for row in rows:
            result.append(
                {
                    "id": row.id,
                    "alert_type": row.alert_type,
                    "source_service": row.source_service,
                    "anomaly_type": row.anomaly_type,
                    "severity": row.severity,
                    "window_start": row.window_start.isoformat(),
                    "window_end": row.window_end.isoformat(),
                    "threshold": row.threshold,
                    "observed_count": row.observed_count,
                    "status": row.status,
                    "fingerprint": row.fingerprint,
                    "created_at": row.created_at.isoformat(),
                }
            )

        return jsonify(result), 200
    finally:
        session.close()