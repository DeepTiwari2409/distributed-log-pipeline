from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

from shared.config import Config
from shared.schemas import AlertSignalEvent


class AlertAggregator:
    def __init__(self):
        self.windows = defaultdict(deque)
        self.cooldowns = {}

    def _key(self, event: AlertSignalEvent) -> str:
        return f"{event.source_service}|{event.anomaly_type}"

    def _prune_old_events(self, key: str, now: datetime) -> None:
        cutoff = now - timedelta(seconds=Config.ALERT_WINDOW_SECONDS)
        window = self.windows[key]

        while window and window[0] < cutoff:
            window.popleft()

    def _cooldown_active(self, key: str, now: datetime) -> bool:
        cooldown_until = self.cooldowns.get(key)
        return cooldown_until is not None and now < cooldown_until

    def record(self, event: AlertSignalEvent) -> dict | None:
        now = datetime.now(timezone.utc)
        key = self._key(event)

        self.windows[key].append(now)
        self._prune_old_events(key, now)

        observed_count = len(self.windows[key])

        if observed_count < Config.ALERT_THRESHOLD_COUNT:
            return None

        if self._cooldown_active(key, now):
            return None

        self.cooldowns[key] = now + timedelta(seconds=Config.ALERT_COOLDOWN_SECONDS)

        severity = "medium"
        if event.severity == "high":
            severity = "high"

        return {
            "alert_type": "threshold_breach",
            "source_service": event.source_service,
            "anomaly_type": event.anomaly_type,
            "severity": severity,
            "window_start": now - timedelta(seconds=Config.ALERT_WINDOW_SECONDS),
            "window_end": now,
            "threshold": Config.ALERT_THRESHOLD_COUNT,
            "observed_count": observed_count,
            "fingerprint": key,
        }