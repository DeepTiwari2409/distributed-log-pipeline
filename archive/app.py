import threading
import time
from collections import deque
from datetime import datetime, timezone
from pydantic import ValidationError

from archive.batcher import ArchiveBatcher
from archive.retry_policy import next_retry_time
from archive.retry_queue import ArchiveUploadTask
from archive.storage import persist_archive_batch
from archive.uploader import build_s3_client
from shared.config import Config
from shared.init_db import init_db
from shared.kafka import build_kafka_consumer
from shared.logging import get_logger
from shared.schemas import ArchiveSignalEvent

logger = get_logger("archive")

consumer = build_kafka_consumer(
    topic=Config.ARCHIVE_TOPIC,
    group_id="log-pipeline-archive-group",
)

batcher = ArchiveBatcher()
s3_client = build_s3_client()
retry_queue = deque()
retry_lock = threading.Lock()


def generate_object_key() -> str:
    now = datetime.now(timezone.utc)
    return (
        f"archives/"
        f"{now.strftime('%Y/%m/%d/%H')}/"
        f"raw_logs_{now.strftime('%Y%m%dT%H%M%S_%fZ')}.json.gz"
    )


def upload_batch(data: bytes, object_key: str) -> None:
    s3_client.put_object(
        Bucket=Config.MINIO_BUCKET,
        Key=object_key,
        Body=data,
        ContentType="application/json",
        ContentEncoding="gzip",
    )


def attempt_upload(task: ArchiveUploadTask) -> bool:
    try:
        upload_batch(task.data, task.object_key)
        persist_archive_batch(
            object_key=task.object_key,
            record_count=task.record_count,
            upload_status="uploaded",
            retry_count=task.attempt - 1,
            last_error=None,
        )
        logger.info(
            "Archive batch uploaded object_key=%s record_count=%s attempt=%s",
            task.object_key,
            task.record_count,
            task.attempt,
        )
        return True
    except Exception as exc:
        if task.attempt >= Config.ARCHIVE_MAX_RETRIES:
            persist_archive_batch(
                object_key=task.object_key,
                record_count=task.record_count,
                upload_status="failed",
                retry_count=task.attempt,
                last_error=str(exc),
            )
            logger.exception(
                "Archive batch permanently failed object_key=%s record_count=%s attempts=%s error=%s",
                task.object_key,
                task.record_count,
                task.attempt,
                exc,
            )
            return False

        retry_task = ArchiveUploadTask(
            object_key=task.object_key,
            data=task.data,
            record_count=task.record_count,
            attempt=task.attempt + 1,
            next_retry_at=next_retry_time(task.attempt + 1),
        )

        with retry_lock:
            retry_queue.append(retry_task)

        logger.exception(
            "Archive batch upload failed, scheduled retry object_key=%s record_count=%s current_attempt=%s next_attempt=%s error=%s",
            task.object_key,
            task.record_count,
            task.attempt,
            retry_task.attempt,
            exc,
        )
        return False


def process_retry_queue() -> None:
    with retry_lock:
        if not retry_queue:
            return

        now = datetime.now(timezone.utc)
        queue_size = len(retry_queue)

        for _ in range(queue_size):
            task = retry_queue.popleft()
            if task.next_retry_at > now:
                retry_queue.append(task)
                continue

            logger.info(
                "Retrying archive upload object_key=%s record_count=%s attempt=%s",
                task.object_key,
                task.record_count,
                task.attempt,
            )

            # do upload outside the queue mutation logic
            success = attempt_upload(task)
            if not success and task.attempt >= Config.ARCHIVE_MAX_RETRIES:
                continue


def retry_worker() -> None:
    logger.info("Archive retry worker started")
    while True:
        try:
            process_retry_queue()
        except Exception as exc:
            logger.exception("Retry worker error: %s", exc)
        time.sleep(1)


def flush_if_needed(force: bool = False) -> None:
    if not force and not batcher.should_flush():
        return

    if not batcher.has_records():
        return

    data, record_count = batcher.prepare_batch()
    task = ArchiveUploadTask(
        object_key=generate_object_key(),
        data=data,
        record_count=record_count,
        attempt=1,
        next_retry_at=datetime.now(timezone.utc),
    )

    attempt_upload(task)
    batcher.clear()


def main() -> None:
    logger.info("Initializing database")
    init_db()

    retry_thread = threading.Thread(target=retry_worker, daemon=True)
    retry_thread.start()

    logger.info(
        "Archive service started topic=%s batch_size=%s flush_interval=%s max_retries=%s",
        Config.ARCHIVE_TOPIC,
        Config.ARCHIVE_BATCH_SIZE,
        Config.ARCHIVE_FLUSH_INTERVAL_SECONDS,
        Config.ARCHIVE_MAX_RETRIES,
    )

    for message in consumer:
        try:
            logger.info(
                "Received archive signal topic=%s partition=%s offset=%s key=%s",
                message.topic,
                message.partition,
                message.offset,
                message.key,
            )

            event = ArchiveSignalEvent.model_validate(message.value)
            batcher.add(event.model_dump(mode="json"))
            flush_if_needed(force=False)

            consumer.commit()
            logger.info(
                "Committed archive offset topic=%s partition=%s offset=%s",
                message.topic,
                message.partition,
                message.offset,
            )
        except ValidationError as exc:
            logger.warning("Invalid archive signal ignored: %s payload=%s", exc, message.value)
            consumer.commit()
        except Exception as exc:
            logger.exception(
                "Unexpected archive error for offset=%s: %s",
                message.offset,
                exc,
            )


if __name__ == "__main__":
    main()