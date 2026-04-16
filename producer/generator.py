import random
import uuid
from datetime import datetime, timedelta, timezone


SOURCE_SERVICES = [
    "auth-service",
    "storage-node",
    "metadata-service",
    "scheduler",
    "backup-engine",
]

HOST_IDS = [f"host-{i}" for i in range(1, 11)]

REGIONS = ["ap-south-1", "us-east-1", "eu-west-1"]

ENVIRONMENTS = ["prod", "staging"]

NORMAL_MESSAGES = [
    "User login completed successfully",
    "Snapshot metadata updated",
    "Background cleanup job completed",
    "Health check passed",
    "Replication cycle completed",
    "Read request served successfully",
]

ANOMALY_MESSAGES = [
    "Authentication failed for user admin",
    "Disk full on storage node",
    "Backup timeout exceeded threshold",
    "Unauthorized API access attempt detected",
    "Metadata corruption detected in volume index",
    "Repeated connection failure to dependent service",
]

LOG_LEVELS = ["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]


def generate_trace_id() -> str:
    return f"trace-{uuid.uuid4().hex[:16]}"


def build_valid_event() -> dict:
    is_anomaly_like = random.random() < 0.30

    message = random.choice(ANOMALY_MESSAGES if is_anomaly_like else NORMAL_MESSAGES)
    log_level = random.choice(["ERROR", "CRITICAL", "WARN"]) if is_anomaly_like else random.choice(["DEBUG", "INFO", "WARN"])

    event_time = datetime.now(timezone.utc)

    if random.random() < 0.10:
        event_time = event_time - timedelta(seconds=random.randint(5, 60))

    source_service = random.choice(SOURCE_SERVICES)

    tags = [source_service.split("-")[0], random.choice(["infra", "security", "storage", "ops"])]

    return {
        "event_id": str(uuid.uuid4()),
        "source_service": source_service,
        "host_id": random.choice(HOST_IDS),
        "timestamp": event_time.isoformat(),
        "log_level": log_level,
        "message": message,
        "trace_id": generate_trace_id(),
        "region": random.choice(REGIONS),
        "environment": random.choice(ENVIRONMENTS),
        "tags": tags,
    }


def build_malformed_event() -> dict:
    event = build_valid_event()
    malformed_type = random.choice(["missing_event_id", "bad_timestamp", "bad_log_level", "missing_message"])

    if malformed_type == "missing_event_id":
        event.pop("event_id", None)
    elif malformed_type == "bad_timestamp":
        event["timestamp"] = "not-a-real-timestamp"
    elif malformed_type == "bad_log_level":
        event["log_level"] = "FATALISH"
    elif malformed_type == "missing_message":
        event.pop("message", None)

    return event