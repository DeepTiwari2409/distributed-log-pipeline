from dataclasses import dataclass
from datetime import datetime


@dataclass
class ArchiveUploadTask:
    object_key: str
    data: bytes
    record_count: int
    attempt: int
    next_retry_at: datetime