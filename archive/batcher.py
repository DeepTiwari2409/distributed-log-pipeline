import gzip
import json
from datetime import datetime, timezone
from io import BytesIO

from shared.config import Config


class ArchiveBatcher:
    def __init__(self):
        self.records = []
        self.last_flush_time = datetime.now(timezone.utc)

    def add(self, record: dict) -> None:
        self.records.append(record)

    def should_flush(self) -> bool:
        if len(self.records) >= Config.ARCHIVE_BATCH_SIZE:
            return True

        elapsed = (datetime.now(timezone.utc) - self.last_flush_time).total_seconds()
        return len(self.records) > 0 and elapsed >= Config.ARCHIVE_FLUSH_INTERVAL_SECONDS

    def has_records(self) -> bool:
        return len(self.records) > 0

    def prepare_batch(self) -> tuple[bytes, int]:
        payload = json.dumps(self.records).encode("utf-8")

        buffer = BytesIO()
        with gzip.GzipFile(fileobj=buffer, mode="wb") as gz:
            gz.write(payload)

        data = buffer.getvalue()
        record_count = len(self.records)
        return data, record_count

    def clear(self) -> None:
        self.records = []
        self.last_flush_time = datetime.now(timezone.utc)