from datetime import datetime, timezone

from shared.db import SessionLocal
from shared.logging import get_logger
from shared.models import ArchiveBatch

logger = get_logger("archive.storage")


def persist_archive_batch(
    object_key: str,
    record_count: int,
    upload_status: str,
    retry_count: int = 0,
    last_error: str | None = None,
) -> int:
    session = SessionLocal()
    try:
        uploaded_at = datetime.now(timezone.utc) if upload_status == "uploaded" else None

        batch = ArchiveBatch(
            object_key=object_key,
            record_count=record_count,
            upload_status=upload_status,
            retry_count=retry_count,
            last_error=last_error,
            uploaded_at=uploaded_at,
        )

        session.add(batch)
        session.commit()
        session.refresh(batch)

        logger.info(
            "Persisted archive batch id=%s object_key=%s record_count=%s status=%s retry_count=%s",
            batch.id,
            batch.object_key,
            batch.record_count,
            batch.upload_status,
            batch.retry_count,
        )
        return batch.id
    finally:
        session.close()