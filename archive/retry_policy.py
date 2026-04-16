from datetime import datetime, timedelta, timezone

from shared.config import Config


def compute_retry_delay_seconds(attempt: int) -> int:
    delay = Config.ARCHIVE_RETRY_BASE_DELAY_SECONDS * (2 ** max(attempt - 1, 0))
    return min(delay, Config.ARCHIVE_RETRY_MAX_DELAY_SECONDS)


def next_retry_time(attempt: int) -> datetime:
    return datetime.now(timezone.utc) + timedelta(seconds=compute_retry_delay_seconds(attempt))