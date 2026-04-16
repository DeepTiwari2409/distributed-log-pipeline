from flask import Blueprint, jsonify
from sqlalchemy import select

from shared.db import SessionLocal
from shared.models import InvalidEvent

invalid_events_bp = Blueprint("invalid_events", __name__)


@invalid_events_bp.get("/invalid-events")
def list_invalid_events():
    session = SessionLocal()
    try:
        rows = session.execute(
            select(InvalidEvent).order_by(InvalidEvent.id.desc()).limit(50)
        ).scalars().all()

        result = []
        for row in rows:
            result.append(
                {
                    "id": row.id,
                    "event_id": row.event_id,
                    "source_service": row.source_service,
                    "failure_reason": row.failure_reason,
                    "payload": row.payload,
                    "created_at": row.created_at.isoformat(),
                }
            )

        return jsonify(result), 200
    finally:
        session.close()