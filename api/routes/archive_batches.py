from flask import Blueprint, jsonify
from sqlalchemy import select

from shared.db import SessionLocal
from shared.models import ArchiveBatch

archive_batches_bp = Blueprint("archive_batches", __name__)


@archive_batches_bp.get("/archive-batches")
def list_archive_batches():
    session = SessionLocal()
    try:
        rows = session.execute(
            select(ArchiveBatch).order_by(ArchiveBatch.id.desc()).limit(50)
        ).scalars().all()

        result = []
        for row in rows:
            result.append(
                {
                    "id": row.id,
                    "object_key": row.object_key,
                    "record_count": row.record_count,
                    "upload_status": row.upload_status,
                    "retry_count": row.retry_count,
                    "last_error": row.last_error,
                    "created_at": row.created_at.isoformat(),
                    "uploaded_at": row.uploaded_at.isoformat() if row.uploaded_at else None,
                }
            )

        return jsonify(result), 200
    finally:
        session.close()